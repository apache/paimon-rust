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
import tempfile

import pyarrow as pa
import pytest

from pypaimon_rust import GlobalIndexResult, PaimonCatalog, Plan, RowIdPlan, RowIdReadIndex, Split, TableType
from pypaimon_rust.data import read_arrow_schema, to_arrow_schema
from pypaimon_rust.datafusion import SQLContext


def test_merge_plan_separates_join_inputs_and_preserves_clause_order():
    from pypaimon_rust import MergeAssignment as A, MergePlan, WhenMatched, WhenNotMatched

    plan = MergePlan.for_join(
        pa.schema([(c, pa.int64()) for c in ("id", "a", "b", "limit", "large")]), ["key", "flag", "val", "new", "unused"],
        {"id": "key"},
        [WhenMatched.update({"b": A.source_column("val")}, "s.key > t.limit AND s.flag = 's.key' /* t.absent */"),
         WhenMatched.delete("s.flag = 'delete'"),
         WhenMatched.update({"a": A.literal(0)})],
        [WhenNotMatched({"a": A.source_column("new")}, "s.key > 0")],
    )
    assert plan.updates.output_schema.names == ["_ROW_ID", "a", "b"]
    assert plan.updates.target_columns == ["_ROW_ID", "id", "a", "b", "limit"]
    assert plan.updates.source_columns == ["key", "flag", "val"]
    assert plan.deletes.target_columns == ["_ROW_ID", "id", "limit"]
    assert plan.deletes.source_columns == ["key", "flag"]
    assert plan.inserts.target_columns == ["id"]
    assert plan.inserts.source_columns == ["key", "new"]
    assert plan.source_projection == ["key", "flag", "val", "new"]


def test_merge_uses_target_field_order_and_first_matching_clause():
    from pypaimon_rust import MergeAssignment as A, MergeBatchExecution, MergePlan, WhenMatched

    schema = pa.schema([("id", pa.int64()), ("a", pa.int32()), ("b", pa.string())])
    matched = [WhenMatched.update({"b": A.literal("new")}, "t.id = 1"),
               WhenMatched.update({"a": A.literal(99)})]
    plan = MergePlan.for_self_merge(schema, matched)
    batch = pa.table({"t._ROW_ID": [10, 11], "t.id": [1, 2],
                      "t.a": pa.array([3, 4], pa.int32()), "t.b": ["x", "y"]})
    updates = MergeBatchExecution.for_updates(batch.schema, plan.updates.output_schema, matched).execute(batch)
    assert updates.schema.names == ["_ROW_ID", "a", "b"]
    assert updates.to_pylist() == [{"_ROW_ID": 10, "a": 3, "b": "new"}, {"_ROW_ID": 11, "a": 99, "b": "y"}]


def test_merge_projections_drive_prejoined_execution():
    from pypaimon_rust.datafusion import (
        MergeAssignment as A, MergeBatchExecution, MergePlan, MergeProjection, WhenMatched, WhenNotMatched,
    )

    value = pa.field("value", pa.int32(), nullable=False, metadata={"field": "keep"})
    target = pa.schema([("id", pa.int64()), value], metadata={"table": "keep"})
    matched = [WhenMatched.update({"value": A.source_column("v")}, "s.v > 0"), WhenMatched.delete()]
    inserts = [WhenNotMatched({"id": A.source_column("k"), "value": A.source_column("v")})]
    plan = MergePlan.for_join(target, ["k", "v", "unused"], {"id": "k"}, matched, inserts)
    row_id = pa.field("_ROW_ID", pa.int64(), nullable=False)
    assert isinstance(plan.updates, MergeProjection)
    assert plan.updates.output_schema.equals(pa.schema([row_id, value]), check_metadata=True)
    assert plan.deletes.output_schema == pa.schema([row_id])
    assert plan.inserts.output_schema.equals(target, check_metadata=True)
    assert plan.inserts.target_columns == ["id"]
    assert plan.deletes.source_columns == ["k", "v"]
    assert plan.source_projection == ["k", "v"]

    joined = pa.table({"t._ROW_ID": [10, 11], "t.id": [1, 2], "s.k": [1, 2],
                       "s.v": pa.array([3, -1], pa.int32())})
    source = pa.table({"s.k": [42], "s.v": pa.array([8], pa.int32())})
    updated = MergeBatchExecution.for_updates(
        input_schema=joined.schema, output_schema=plan.updates.output_schema, when_matched=matched,
    ).execute(joined)
    deleted = MergeBatchExecution.for_deletes(input_schema=joined.schema, when_matched=matched).execute(joined)
    inserted = MergeBatchExecution.for_inserts(
        input_schema=source.schema, output_schema=plan.inserts.output_schema, when_not_matched=inserts,
    ).execute(source)
    for rows, projection in [(updated, plan.updates), (deleted, plan.deletes), (inserted, plan.inserts)]:
        assert rows.schema.equals(projection.output_schema, check_metadata=True)
    assert updated.to_pylist() == [{"_ROW_ID": 10, "value": 3}]
    assert deleted.to_pylist() == [{"_ROW_ID": 11}]
    assert inserted.to_pylist() == [{"id": 42, "value": 8}]


def test_merge_matched_actions_share_one_ordered_evaluation():
    from pypaimon_rust.datafusion import MergeAssignment as A, MergeBatchExecution, WhenMatched

    schema = pa.schema([("_ROW_ID", pa.int64()), ("value", pa.int64())])
    calls = []

    def assign(batch):
        calls.extend(batch["s.v"].to_pylist())
        return batch["s.v"]

    clauses = [WhenMatched.delete("s.v < 0"), WhenMatched.update({"value": A.function(assign)}, "s.v != 0")]
    joined = pa.table({"t._ROW_ID": [1, 2, 3, 1], "s.v": [4, -2, None, 0]})
    op = MergeBatchExecution.for_matched(joined.schema, schema, clauses)
    updates, deletes = op.execute(joined)
    assert updates.schema == schema
    assert updates.to_pylist() == [{"_ROW_ID": 1, "value": 4}]
    assert deletes.equals(pa.array([2]))
    assert calls == [4]
    empty, ids = op.execute(joined.slice(0, 0))
    assert empty.schema == schema and empty.num_rows == 0
    assert ids.type == pa.int64() and not len(ids)
    for a, b in [(1, -1), (-1, -1), (1, 1)]:
        batch = pa.table({"t._ROW_ID": pa.chunked_array([[7], [7]]), "s.v": [a, b]})
        with pytest.raises(ValueError, match="multiple source rows"):
            op.execute(batch)


def test_merge_plan_omits_inactive_branches():
    from pypaimon_rust import MergeAssignment as A, MergePlan, WhenMatched, WhenNotMatched

    schema = pa.schema([("a", pa.int32()), ("b", pa.int64())])
    update = MergePlan.for_self_merge(schema, [WhenMatched.update({"b": A.literal(1)})])
    assert update.deletes is update.inserts is None
    assert update.updates.target_columns == ["_ROW_ID"]
    delete = MergePlan.for_join(schema, ["k"], {"a": "k"}, [WhenMatched.delete()], [])
    assert delete.updates is delete.inserts is None
    insert = MergePlan.for_join(schema, ["k", "v"], {"a": "k"}, [],
                                [WhenNotMatched({"b": A.source_column("v")})])
    assert insert.updates is insert.deletes is None
    assert insert.inserts.source_columns == ["k", "v"]


def test_merge_empty_update_still_precedes_delete():
    from pypaimon_rust import MergeBatchExecution, MergePlan, WhenMatched

    matched = [WhenMatched.update({}, "t.v = 1"), WhenMatched.delete()]
    plan = MergePlan.for_self_merge(pa.schema([("v", pa.int64())]), matched)
    assert plan.updates is None
    assert plan.deletes.target_columns == ["_ROW_ID", "v"]
    batch = pa.table({"t._ROW_ID": [10, 11], "t.v": [1, 2]})
    assert MergeBatchExecution.for_deletes(batch.schema, matched).execute(batch).to_pylist() == [{"_ROW_ID": 11}]


def test_self_merge_preserves_callback_schema_and_source_row_id():
    from pypaimon_rust import MergeAssignment, MergePlan, WhenMatched

    def increment(rows):
        assert rows.column_names == ["v", "_ROW_ID"]
        assert rows.schema.metadata == {b"unit": b"kWh"}
        return rows["_ROW_ID"]

    clauses = [WhenMatched.update({"v": MergeAssignment.function(increment)}, "s._ROW_ID > 0")]
    plan = MergePlan.for_self_merge(pa.schema([("v", pa.int64())]), clauses, ["v"])
    for value in (7, 8):
        batch = pa.table({"_ROW_ID": [0, value], "v": [2, 3]}, metadata={"unit": "kWh"})
        updates, _ = plan.self_merge_execution(batch)
        assert updates.to_pylist() == [{"_ROW_ID": value, "v": value}]


@pytest.mark.parametrize("row_id", ["_ROW_ID", "t._ROW_ID"])
def test_merge_callback_with_only_row_id(row_id):
    from pypaimon_rust import MergeAssignment, MergeBatchExecution, WhenMatched

    def copy_id(rows):
        assert rows.column_names == ["t._ROW_ID"]
        assert rows.schema.metadata == {b"table": b"events"}
        return rows["t._ROW_ID"]

    clauses = [WhenMatched.update({"v": MergeAssignment.function(copy_id)})]
    output = pa.schema([("_ROW_ID", pa.int64()), ("v", pa.int64())])
    batch = pa.table({row_id: [7]}, metadata={"table": "events"})
    execution = MergeBatchExecution.for_updates(batch.schema, output, clauses)
    assert execution(batch).to_pylist() == [{"_ROW_ID": 7, "v": 7}]


def test_merge_execution_resolves_aliased_row_id_once():
    from pypaimon_rust import MergeAssignment, MergeBatchExecution, WhenMatched

    rows = pa.table({"t.rid": [7, 8], "t.v": [10, 20]})
    row_id = pa.field("rid", pa.int64(), nullable=False, metadata={"id": "kept"})
    schema = pa.schema([row_id], metadata={"table": "test"})
    updates = schema.append(pa.field("v", pa.int64()))
    clauses = [WhenMatched.delete("t.rid = 7"), WhenMatched.update({"v": MergeAssignment.literal(33)})]
    matched = MergeBatchExecution.for_matched(rows.schema, updates, clauses)
    delete = MergeBatchExecution.for_deletes(rows.schema, clauses, output_schema=schema)
    for batch in (rows, rows.to_batches()[0]):
        changed, ids = matched.execute(batch)
        assert changed.schema.equals(updates, check_metadata=True)
        assert changed.to_pylist() == [{"rid": 8, "v": 33}]
        assert ids.to_pylist() == [7]
        deleted = delete.execute(batch)
        assert deleted.schema.equals(schema, check_metadata=True)
        assert deleted.to_pylist() == [{"rid": 7}]


@pytest.mark.parametrize("name", ["t.rid", "t._ROW_ID", "_ROW_ID"])
def test_merge_execution_rejects_duplicate_action_ids(name):
    from pypaimon_rust import MergeBatchExecution, WhenMatched

    field = pa.field(name, pa.int64())
    row_id = pa.field(name.removeprefix("t."), pa.int64())
    clauses = [WhenMatched.delete()]
    with pytest.raises(ValueError, match="ambiguous"):
        MergeBatchExecution.for_deletes(pa.schema([field, field]), clauses, output_schema=pa.schema([row_id]))
    with pytest.raises(ValueError, match="ambiguous"):
        MergeBatchExecution.for_updates(pa.schema([field]), pa.schema([row_id, row_id]), clauses)
    with pytest.raises(ValueError, match="_ROW_ID"):
        MergeBatchExecution.for_updates(pa.schema([field]), pa.schema([("v", pa.int32())]), clauses)


def test_merge_plan_validates_references_at_planning_time():
    from pypaimon_rust import MergeAssignment as A, MergePlan, WhenMatched

    schema = pa.schema([("id", pa.int64()), ("v", pa.int32())])
    for on, action, error in [
        ({}, WhenMatched.delete(), "join keys"),
        ({"missing": "k"}, WhenMatched.delete(), "target column"),
        ({"id": "missing"}, WhenMatched.delete(), "source column"),
        ({"id": "k"}, WhenMatched.update({}, "s.missing > 1"), "source column"),
        ({"id": "k"}, WhenMatched.update({"v": A.source_column("missing")}), "source column"),
        ({"id": "k"}, WhenMatched.delete("t.missing > 1"), "target column"),
    ]:
        with pytest.raises(ValueError, match=error):
            MergePlan.for_join(schema, ["k"], on, [action], [])
    with pytest.raises(TypeError):
        MergePlan.for_self_merge(schema, [WhenMatched.delete()], when_not_matched=[])


def test_merge_join_can_target_virtual_row_id():
    from pypaimon_rust import MergeAssignment, MergeBatchExecution, MergePlan, WhenMatched, WhenNotMatched

    schema = pa.schema([("v", pa.int64())], metadata={"table": "keep"})
    inserts = [WhenNotMatched({"v": MergeAssignment.literal(1)})]
    for target in [schema, schema.append(pa.field("_ROW_ID", pa.int64()))]:
        plan = MergePlan.for_join(target, ["r"], {"_ROW_ID": "r"}, [WhenMatched.delete()], inserts)
        assert plan.deletes.target_columns == ["_ROW_ID"]
        assert plan.deletes.source_columns == ["r"]
        assert plan.inserts.output_schema.equals(schema, check_metadata=True)
        rows = pa.table({"s.r": [3]})
        insert = MergeBatchExecution.for_inserts(rows.schema, plan.inserts.output_schema, inserts)
        assert insert.execute(rows).to_pylist() == [{"v": 1}]
        with pytest.raises(ValueError, match="_ROW_ID"):
            MergePlan.for_self_merge(target, [WhenMatched.update({"_ROW_ID": MergeAssignment.literal(1)})])
    with pytest.raises(ValueError, match="source column"):
        MergePlan.for_join(schema, ["r"], {"v": "_ROW_ID"}, [WhenMatched.delete()], [])
    with pytest.raises(ValueError, match="unknown"):
        MergePlan.for_join(schema, ["r"], {"v": "r"}, [],
                           [WhenNotMatched({"unknown": MergeAssignment.literal(0)})])


def test_merge_plan_disables_pruning_for_literals_outside_the_field_range():
    from pypaimon_rust import MergePlan, WhenMatched

    for bits in (8, 16, 32):
        schema = pa.schema([("v", getattr(pa, f"int{bits}")())])
        limit = 1 << (bits - 1)
        valid = WhenMatched.delete(f"s.v < {limit - 1}")
        assert MergePlan.for_self_merge(schema, [valid]).scan_predicate["literals"] == [limit - 1]
        for sql in (f"s.v < {limit}", f"t.v IN (0, {limit})", f"s.v BETWEEN 0 AND {limit}",
                    f"t.v > {-limit - 1}"):
            plan = MergePlan.for_self_merge(schema, [valid, WhenMatched.delete(sql)])
            assert plan.scan_predicate is None


def test_merge_plan_self_scan_combines_aliases_without_calling_functions():
    from pypaimon_rust import MergeAssignment as A, MergePlan, WhenMatched

    def callback(_):
        pytest.fail("planning must not evaluate SET expressions")

    fields = ["a", "b", "input", "flag", "large"]
    schema = pa.schema([(name, pa.int64()) for name in fields])
    matched = [WhenMatched.update({"b": A.function(callback), "a": A.source_column("b")},
                                  "s.flag AND t._ROW_ID > 0"), WhenMatched.delete()]
    plan = MergePlan.for_self_merge(schema, matched, ["input"])
    assert plan.inserts is None
    assert plan.source_projection == plan.updates.source_columns == plan.deletes.source_columns == []
    assert plan.updates.target_columns == ["_ROW_ID", "b", "input", "flag"]
    assert plan.deletes.target_columns == ["_ROW_ID", "flag"]
    assert MergePlan.for_self_merge(schema, matched).updates.target_columns == ["_ROW_ID"] + fields


def test_merge_plan_prunes_only_fully_translatable_self_scans():
    from pypaimon_rust import MergePlan, WhenMatched

    schema = pa.schema([("UserID", pa.int32()), ("flag", pa.bool_()), ("text", pa.string())])

    def predicate(*conditions):
        return MergePlan.for_self_merge(schema, [WhenMatched.delete(c) for c in conditions]).scan_predicate

    result = predicate("t.UserID IN (1, 3) AND s.flag = true", "s.text = 't.id'")
    assert result["method"] == "or"
    first, second = result["children"]
    assert first["method"] == "and"
    assert first["children"][0] == dict(method="in", field="UserID", index=0, literals=[1, 3])
    assert first["children"][1]["literals"] == [True]
    assert second["literals"] == ["t.id"]
    assert predicate("s.flag = true", None) is None
    assert predicate("s.flag = t.flag") is None
    assert predicate("s.UserID = 1", "s.text LIKE 'x%'") is None


def test_merge_nested_inputs_and_escaped_literals():
    from pypaimon_rust import MergeBatchExecution, MergePlan, WhenMatched

    rows = pa.table({"t._ROW_ID": [11, 22], "t.addr": [{"city": 1}, {"city": 2}],
                     "s.arr": [[1], [2]], "t.text": ["a'b", "a''b"]})
    for sql, column in [('t.addr.city = 2', 't.addr'), ('"t.addr".city = 2', 't.addr'),
                        ('s.arr[1] = 2', 's.arr'), ("t.text = 'a''''b'", 't.text')]:
        plan = MergePlan.for_join(pa.schema([(c, pa.int32()) for c in ("id", "addr", "text")]),
                         ["key", "arr"], {"id": "key"},
                         [WhenMatched.delete(sql)], [])
        assert plan.deletes.target_columns == ["_ROW_ID", "id"] + ([column[2:]] if column.startswith("t.") else [])
        assert plan.deletes.source_columns == (["key", "arr"] if column == "s.arr" else ["key"])
        delete = MergeBatchExecution.for_deletes(rows.schema, [WhenMatched.delete(sql)])
        assert delete.execute(rows)["_ROW_ID"].to_pylist() == [22]


@pytest.mark.parametrize("alias", ["s", "t"])
def test_merge_subquery_alias_does_not_capture_outer_rows(alias):
    from pypaimon_rust import MergeBatchExecution, MergePlan, WhenMatched

    rows = pa.table({"t._ROW_ID": [11, 22], "t.key": [2, 1]})
    sql = f"EXISTS (SELECT 1 FROM (VALUES (1)) AS {alias}(id) WHERE {alias}.id = 2)"
    plan = MergePlan.for_join(pa.schema([("key", pa.int64())]), ["id"], {"key": "id"}, [WhenMatched.delete(sql)], [])
    assert plan.deletes.target_columns == ["_ROW_ID", "key"]
    delete = MergeBatchExecution.for_deletes(rows.schema, [WhenMatched.delete(sql)])
    assert delete.execute(rows).num_rows == 0


def test_read_arrow_schema_preserves_declared_nullability():
    fields = [
        {"id": 0, "name": "id", "type": "INT NOT NULL"},
        {"id": 1, "name": "items", "type": {"type": "ARRAY", "element": "INT NOT NULL"}},
    ]
    schema = read_arrow_schema(json.dumps(fields))
    assert not schema.field("id").nullable
    assert schema.field("items").nullable
    assert not schema.field("items").type.value_field.nullable


def test_declared_schema_separates_recursive_comments_from_storage_metadata():
    row = {"type": "ROW", "fields": [{"id": 7, "name": "x", "type": "INT NOT NULL", "description": "child"}]}
    fields = json.dumps([
        {"id": 1, "name": "r", "type": row, "description": "parent"},
        {"id": 2, "name": "a", "type": {"type": "ARRAY", "element": row}},
        {"id": 3, "name": "m", "type": {"type": "MAP", "key": "INT", "value": row}},
    ])
    storage = read_arrow_schema(fields)
    declared = to_arrow_schema(fields)
    assert declared == storage
    assert storage[0].metadata == {b"PARQUET:field_id": b"1"}
    assert storage[0].type[0].metadata is None
    assert declared[0].metadata == {b"description": b"parent"}
    assert declared[1].metadata is None
    for nested in (declared[0].type, declared[1].type.value_type, declared[2].type.item_type):
        assert nested[0].metadata == {b"description": b"child"}
        assert not nested[0].nullable


def _make_table_with_data(warehouse):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": warehouse})
    ctx.sql("CREATE SCHEMA paimon.rdb")
    ctx.sql("CREATE TABLE paimon.rdb.t (id INT, name STRING)")
    ctx.sql("INSERT INTO paimon.rdb.t VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    catalog = PaimonCatalog({"warehouse": warehouse})
    return catalog.get_table("rdb.t")


def test_scan_and_reader_convenience_methods(tmp_path):
    builder = _make_table_with_data(str(tmp_path)).new_read_builder().with_projection(["id"])
    scan, read = builder.new_scan(), builder.new_read()
    assert scan.with_row_position_slice(1, 3) is scan
    plan = scan.plan()
    assert plan.stats().final_splits == len(plan)
    assert read.to_arrow(plan, parallelism=2).to_pydict() == {"id": [2, 3]}
    assert list(read.to_iterator(plan.splits())) == [(2,), (3,)]
    for method in (read.to_arrow, read.to_arrow_batch_reader):
        with pytest.raises(TypeError):
            method(plan, 2)
    with read.to_arrow_batch_reader(plan.splits(), parallelism=2, blob_parallelism=1) as batches:
        assert batches.read_all().equals(read.to_arrow(plan))
        assert batches.schema.equals(read.to_arrow([]).schema, check_metadata=True)
    with pytest.raises(ValueError, match="blob_parallelism"):
        read.to_arrow([], blob_parallelism=0)
    with pytest.raises(ValueError):
        scan.with_row_position_slice(3, 2)
    assert read.to_arrow(scan.plan()).num_rows == 2


@pytest.mark.parametrize("kind", [False, True])
def test_reader_projection_is_consistent_across_entry_points(tmp_path, kind):
    builder = _make_table_with_data(str(tmp_path)).new_read_builder().with_include_row_kind(kind)
    plan = builder.new_scan().plan()
    read = builder.new_read(columns=[("key", ["id"]), ("copy", ["id"])])
    assert read.raw_files(plan.splits()[0]) is None
    for source in (plan, plan[:0]):
        expected = read.to_arrow(source)
        assert expected.column_names == (["_row_kind"] if kind else []) + ["key", "copy"]
        assert expected["key"].to_pylist() == ([1, 2, 3] if source else [])
        assert expected["key"].equals(expected["copy"])
        with read.to_arrow_batch_reader(source) as reader:
            assert reader.read_all().equals(expected)
        if kind:
            expected = expected.rename_columns(["rowkind", "key", "copy"])
        for reader in (read.read_arrow(source), *read.read_plans([source])):
            assert pa.Table.from_batches(list(reader), schema=reader.schema).equals(expected)
        assert pa.Table.from_batches(read.read(source), schema=expected.schema).equals(expected)
        assert read.read_arrow(source, include_row_kind=False).schema.names == ["key", "copy"]


def test_public_context_annotations_resolve_to_sdk_types():
    from typing import get_type_hints

    from pypaimon_rust import ReadContext, ScanContext, TableRead, TableScan
    from pypaimon_rust.reading import ReadContext as Reader, ScanContext as Scanner

    assert ReadContext is Reader and ScanContext is Scanner
    assert get_type_hints(ScanContext.__call__)["return"] is TableScan
    assert get_type_hints(ReadContext.__call__)["return"] is TableRead
    assert get_type_hints(ReadContext.read_split)["return"] is Split


def test_integration_methods_belong_to_their_reader(tmp_path):
    from functools import partial

    builder = _make_table_with_data(str(tmp_path)).new_read_builder()
    standalone = builder.new_read()

    class Adapter:
        reader_methods = {"get_reader": partial(lambda reader: reader)}

    reader = builder.new_read(context=Adapter())
    assert reader.get_reader() is reader
    assert "get_reader" in dir(reader)
    assert not hasattr(standalone, "get_reader")
    assert "get_reader" not in dir(standalone)
    assert not hasattr(type(reader), "get_reader")


def test_only_foreign_splits_call_the_adapter(tmp_path):
    builder = _make_table_with_data(str(tmp_path)).new_read_builder()
    plan = builder.new_scan().plan()
    standalone = builder.new_read()
    for name in ("table", "predicate", "read_type", "output_projection", "to_torch", "to_ray"):
        assert not hasattr(standalone, name)

    splits = plan.splits()
    foreign = object()
    calls = []

    class Adapter:
        def read_split(self, split):
            assert split is foreign
            calls.append(split)
            return splits[0]

    reader = builder.new_read(context=Adapter())
    expected = standalone.to_arrow(plan)
    for source in (plan, splits, tuple(splits), iter(splits)):
        assert reader.to_arrow(source).equals(expected)
    assert not calls
    mixed = iter([splits[0], foreign, *splits[1:]])
    assert reader.to_arrow(mixed).equals(standalone.to_arrow([splits[0], *splits]))
    assert calls == [foreign]
    calls.clear()
    RowIdReadIndex(iter([splits[0], foreign]), _convert_split=Adapter().read_split)
    assert calls == [foreign]


def test_arrow_collection_propagates_missing_file_error(tmp_path):
    builder = _make_table_with_data(str(tmp_path)).new_read_builder()
    plan = builder.new_scan().plan()
    next(tmp_path.rglob("*.parquet")).unlink()
    # An exception raised during stream polling must stay a Python error.
    with pytest.raises((OSError, RuntimeError, ValueError), match="parquet"):
        builder.new_read().to_arrow(plan)


class _ScanFactory:
    def __init__(self, warehouse):
        self.warehouse = warehouse

    def __call__(self):
        table = PaimonCatalog({"warehouse": self.warehouse}).get_table("rdb.t")
        return table.new_read_builder().new_scan(context=self, balanced_shards=True)


def test_worker_factory_needs_no_selector_arguments(tmp_path):
    warehouse = str(tmp_path)
    read = _make_table_with_data(warehouse).new_read_builder().new_read()
    factory = _ScanFactory(warehouse)
    for scan in (factory().with_shard(1, 2),
                 factory().with_row_position_slice(0, 1),
                 factory().with_chunk_shuffle(42, 1).with_shard(0, 2)):
        restored = pickle.loads(pickle.dumps(scan))
        assert read.to_arrow(restored.plan()).equals(read.to_arrow(scan.plan()))


def test_balanced_shards_and_python_integer_shuffle(tmp_path):
    builder = _make_table_with_data(str(tmp_path)).new_read_builder()
    read = builder.new_read()

    def ids(scan):
        return read.to_arrow(scan.plan())["id"].to_pylist()

    assert ids(builder.new_scan().with_shard(0, 2, balanced=True)) == [1, 2]
    for context in (None, object()):
        scan = builder.new_scan(context=context)
        assert ids(scan.with_shard(0, 2)) == ids(builder.new_scan().with_shard(0, 2))
        scan = builder.new_scan(context=context, balanced_shards=True)
        assert ids(scan.with_shard(0, 2)) == [1, 2]
        assert ids(scan.with_shard(0, 2, balanced=False)) == ids(builder.new_scan().with_shard(0, 2))
    seed = 2 ** 90 + 37
    assert ids(builder.new_scan().with_chunk_shuffle(seed, 1)) == ids(
        builder.new_scan().with_chunk_shuffle(str(seed), 1))


def test_read_projection_rejects_empty_paths_and_preserves_duplicate_names(tmp_path):
    table = _make_table_with_data(str(tmp_path))
    builder = table.new_read_builder()
    with pytest.raises(ValueError, match="non-empty column path"):
        builder.new_read(columns=[("x", [])])
    for invalid in (["id"], {"x": "id"}, [("x", "id")]):
        with pytest.raises(TypeError):
            builder.new_read(columns=invalid)

    plan = builder.new_scan().plan()
    assert builder.new_read(columns=[]).to_arrow(plan).shape == (3, 0)
    fields = table.schema().fields
    builder.with_read_type(json.dumps({"type": "ROW", "fields": [
        {"id": fields[0].id, "name": "same", "type": "INT"},
        {"id": fields[1].id, "name": "same", "type": "STRING"},
    ]}))
    plain = builder.new_read().to_arrow(plan)
    reader = builder.with_include_row_kind(True).new_read()
    for splits in (plan, []):
        with pytest.raises(ValueError, match="Ambiguous.*same"):
            builder.new_read(columns=[("one", ["same"]), ("two", ["same"])]).to_arrow(splits)
        result = reader.to_arrow(splits)
        assert result.column_names == ["_row_kind", "same", "same"]
        assert result.schema.types[1:] == plain.schema.types
        assert result.column(1).to_pylist() == ([1, 2, 3] if splits else [])
        assert result.column(2).to_pylist() == (["a", "b", "c"] if splits else [])


def test_row_kind_is_separate_from_renamed_data_fields(tmp_path):
    table = _make_table_with_data(str(tmp_path))
    fields = table.schema().fields
    builder = table.new_read_builder().with_include_row_kind(True)
    builder.with_read_type(json.dumps({"type": "ROW", "fields": [
        {"id": fields[0].id, "name": "rowkind", "type": "INT"},
        {"id": fields[1].id, "name": "name", "type": "STRING"},
    ]}))
    reader = builder.new_read(columns=[("value", ["rowkind"])])
    plan = builder.new_scan().plan()
    assert reader.to_arrow(plan).to_pydict() == {"_row_kind": ["+I"] * 3, "value": [1, 2, 3]}
    assert reader.read_arrow([]).schema.names == ["rowkind", "value"]
    assert builder.new_read(columns=[("name", ["name"])]).to_arrow(plan).column_names == ["_row_kind", "name"]


def test_chunk_shuffle_validates_before_replacing_selection(tmp_path):
    class Seed(int):
        def __str__(self):
            return "invalid"

    builder = _make_table_with_data(str(tmp_path)).new_read_builder()
    reader = builder.new_read()

    def ids(scan):
        return reader.to_arrow(scan.plan()).column(0).to_pylist()

    for seed, text in [(Seed(7), "7"), (Seed(-(10 ** 5000)), "-1" + "0" * 5000)]:
        before = builder.new_scan().with_shard(0, 2, balanced=True).with_chunk_shuffle(seed, 1)
        after = builder.new_scan().with_chunk_shuffle(text, 1).with_shard(0, 2)
        assert ids(before) == ids(after)

    for context in (None, object()):
        with pytest.raises((ValueError, RuntimeError), match="missing"):
            (builder.with_projection(["missing"]).new_scan(context=context)
             .with_chunk_shuffle(7, 1).plan())
        builder.with_projection(["id", "name"])
        scan = builder.new_scan(context=context).with_chunk_shuffle(7, 1)
        expected = ids(scan)
        for seed, size in [(True, 1), (False, 1), (8, 2 ** 63)]:
            with pytest.raises(ValueError, match="seed|chunk_size"):
                scan.with_chunk_shuffle(seed, size)
            assert ids(scan) == expected
        with pytest.raises(ValueError, match="chunk_shuffle"):
            scan.with_row_position_slice(0, 1)
        assert ids(scan) == expected
        scan = builder.new_scan(context=context).with_row_position_slice(0, 1)
        with pytest.raises((ValueError, NotImplementedError), match="chunk_shuffle"):
            scan.with_chunk_shuffle(7, 1)
        assert ids(scan) == [1]


def test_python_read_options_are_resolved_by_the_reader(tmp_path):
    table = _make_table_with_data(str(tmp_path))
    with pytest.raises(ValueError, match="latest-delta"):
        table.copy({"scan.mode": "latest-delta"}).new_read_builder().new_stream_scan()
    for option in ("0", "-1", "invalid"):
        builder = table.copy({"read.parallelism": option}).new_read_builder()
        reader = builder.new_read()
        with pytest.raises(ValueError, match="read.parallelism"):
            reader.read_arrow([])
        plan = builder.new_scan().plan()
        with pytest.raises(ValueError, match="read.parallelism"):
            reader.read_plans([plan])
        stream = reader.read_arrow(plan, parallelism=1)
        assert pa.RecordBatchReader.from_stream(stream).read_all().num_rows == 3
        stream, = reader.read_plans([plan], parallelism=1)
        assert pa.RecordBatchReader.from_stream(stream).read_all().num_rows == 3


def test_bucket_join_plans_only_matching_bucket_counts(tmp_path):
    warehouse = str(tmp_path)
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": warehouse})
    ctx.sql("CREATE SCHEMA paimon.rdb")
    ctx.sql("CREATE TABLE paimon.rdb.t (id INT) WITH ('bucket'='2', 'bucket-key'='id')")
    ctx.sql("INSERT INTO paimon.rdb.t VALUES (1), (2), (3)")
    table = PaimonCatalog({"warehouse": warehouse}).get_table("rdb.t")
    scan = table.new_read_builder().new_scan()
    plan = scan.plan()
    ctx.sql("INSERT INTO paimon.rdb.t VALUES (99)")
    buckets = plan.group_by_bucket()
    assert set(buckets) == set(plan.group_by_bucket())
    for part in (plan[:1], plan.split_by_size(2)[0]):
        grouped = part.group_by_bucket()
        assert sorted(path for bucket in grouped.values() for path in bucket.file_paths()) == sorted(part.file_paths())
    assert sum(map(len, buckets.values())) == len(plan) > 0
    assert sorted(path for part in buckets.values() for path in part.file_paths()) == sorted(plan.file_paths())
    for bucket, part in buckets.items():
        assert part.snapshot_id() == plan.snapshot_id()
        assert part.snapshot().id == plan.snapshot_id()
        assert part.stats().final_splits == len(part)
        assert part.stats().split_candidates_built == plan.stats().split_candidates_built
        assert all(split.bucket() == bucket for split in part.splits())
    assert len(scan.plan().file_paths()) > len(plan.file_paths())
    with pytest.raises(ValueError, match="fixed positive"):
        _make_table_with_data(str(tmp_path / "unbucketed")).new_read_builder().new_scan().plan().group_by_bucket()


def test_bucket_check_cannot_reuse_pre_grouped_splits(tmp_path):
    warehouse = str(tmp_path)
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": warehouse})
    ctx.sql("CREATE SCHEMA paimon.rdb")
    ctx.sql("CREATE TABLE paimon.rdb.t (id INT PRIMARY KEY, v STRING) WITH ('bucket'='2')")
    ctx.sql("INSERT INTO paimon.rdb.t VALUES (1, 'a'), (2, 'b')")
    scan = PaimonCatalog({"warehouse": warehouse}).get_table("rdb.t").new_read_builder().new_scan()
    plan = scan.plan()
    selected = GlobalIndexResult.from_splits(plan.snapshot_id(), plan.splits())
    with pytest.raises(ValueError, match="split-based"):
        scan.with_global_index_result(selected).plan().group_by_bucket()


def test_scan_tracks_global_index_use_independently_of_split_ranges(tmp_path):
    import pickle

    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.rdb")
    ctx.sql("CREATE TABLE paimon.rdb.t (id INT) WITH ("
            "'bucket'='-1', 'data-evolution.enabled'='true', 'row-tracking.enabled'='true')")
    ctx.sql("INSERT INTO paimon.rdb.t (id) VALUES (1), (3)")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("rdb.t")

    def plan(key):
        return table.new_read_builder().with_filter(
            {"method": "equal", "field": "id", "literals": [key]}).new_scan().plan()

    assert not plan(9).used_global_index()
    table.new_global_index_build_builder().with_index_type("btree").with_index_column("id").execute()
    for ranges in ([], [(0, 1)]):
        explicit = table.new_read_builder().with_row_ranges(ranges).new_scan().plan()
        assert not explicit.used_global_index()
    for key in (1, 2, 9):
        result = plan(key)
        assert result.used_global_index()
        assert pickle.loads(pickle.dumps(result[:0])).used_global_index()


def test_split_min_max_reuses_one_captured_plan(tmp_path):
    import pickle

    table = _make_table_with_data(str(tmp_path))
    plan = table.new_read_builder().new_scan().plan()
    assert not plan.used_global_index()
    assert not plan.has_query_auth_rules()
    assert not plan[:0].used_global_index()
    assert plan.split_min_max("id") == [(1, 3)]
    assert len(plan.splits()) == 1
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("INSERT INTO paimon.rdb.t VALUES (99, 'z')")
    assert plan.split_min_max("name") == [("a", "c")]
    assert plan[:].split_min_max("id") == [(1, 3)]
    assert plan.split_by_size(1)[0].split_min_max("id") == [(1, 3)]
    with pytest.raises(ValueError, match="Unknown column"):
        plan.split_min_max("missing")
    restored = pickle.loads(pickle.dumps(plan))
    assert restored.file_paths() == plan.file_paths()
    with pytest.raises(ValueError, match="live scan plan"):
        restored.split_min_max("id")


def test_split_min_max_keeps_unknown_splits_in_plan_order(tmp_path):
    warehouse = str(tmp_path)
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": warehouse})
    ctx.sql("CREATE SCHEMA paimon.rdb")
    ctx.sql("CREATE TABLE paimon.rdb.t (p INT, v INT) PARTITIONED BY (p) "
            "WITH ('metadata.stats-mode'='full')")
    ctx.sql("INSERT INTO paimon.rdb.t VALUES (1, 9), (1, 7), (2, NULL), (3, 4)")
    builder = PaimonCatalog({"warehouse": warehouse}).get_table("rdb.t").new_read_builder()
    plan = builder.new_scan().plan()
    assert len(plan) == 3
    read = builder.new_read()
    partitions = [read.read([split])[0].column("p")[0].as_py() for split in plan.splits()]
    expected = {1: (7, 9), 2: None, 3: (4, 4)}
    assert plan.split_min_max("v") == [expected[p] for p in partitions]
    groups = plan.group_by_range(plan, "v", "v", 2)
    assert len(groups) == 2
    assert groups[0].lower is None and groups[-1].upper is None
    assert groups[0].upper == groups[1].lower
    for group in groups:
        lo, hi = group.lower, group.upper
        for side in (group.left, group.right):
            assert side.snapshot_id() == plan.snapshot_id()
            assert side.split_min_max("v") == [
                pair for pair in plan.split_min_max("v")
                if pair is None or ((lo is None or pair[1] >= lo) and (hi is None or pair[0] < hi))]
    with pytest.raises(ValueError, match="positive"):
        plan.group_by_range(plan, "v", "v", 0)
    single, = plan.group_by_range(plan, "v", "v", 1)
    assert single.lower is single.upper is None
    assert single.left.file_paths() == single.right.file_paths() == plan.file_paths()


def test_range_groups_preserve_both_inputs_and_skip_minimum_cut(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.rdb")
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    plans = []
    for name, key in [("a", "k"), ("b", "fk")]:
        ctx.sql(f"CREATE TABLE paimon.rdb.{name} (p INT, {key} INT, missing STRING) "
                "PARTITIONED BY (p) WITH ('metadata.stats-mode'='full')")
        ctx.sql(f"INSERT INTO paimon.rdb.{name} VALUES (1, 1, NULL), (2, 2, NULL)")
        plans.append(catalog.get_table(f"rdb.{name}").new_read_builder().new_scan().plan())
    left, right = plans
    groups = left.group_by_range(right, left_key="k", right_key="fk", count=2)
    assert [(g.lower, g.upper) for g in groups] == [(None, 2), (2, None)]
    for value, group in enumerate(groups, 1):
        assert group.left.split_min_max("k") == group.right.split_min_max("fk") == [(value, value)]
        assert set(group.left.file_paths()).issubset(left.file_paths())
        assert set(group.right.file_paths()).issubset(right.file_paths())
    assert right.split_min_max("missing") == [None, None]
    with pytest.raises(ValueError, match="same type"):
        left.group_by_range(right, "k", "missing", 2)


def test_split_min_max_preserves_types_and_unknown_ranges(tmp_path):
    from datetime import date, datetime
    from decimal import Decimal

    warehouse = str(tmp_path)
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": warehouse})
    ctx.sql("CREATE SCHEMA paimon.rdb")
    ctx.sql("CREATE TABLE paimon.rdb.t (d DATE, n DECIMAL(9,2), t TIMESTAMP(6), absent INT) "
            "WITH ('metadata.stats-mode'='full')")
    ctx.sql("INSERT INTO paimon.rdb.t VALUES "
            "(DATE '2025-08-22', 1234.56, TIMESTAMP '2026-01-01 00:00:01.123456', NULL)")
    table = PaimonCatalog({"warehouse": warehouse}).get_table("rdb.t")
    plan = table.new_read_builder().new_scan().plan()
    for column, value in [("d", date(2025, 8, 22)), ("n", Decimal("1234.56")),
                          ("t", datetime(2026, 1, 1, 0, 0, 1, 123456))]:
        assert plan.split_min_max(column) == [(value, value)]
    assert plan.split_min_max("absent") == [None]
    empty = table.new_read_builder().with_limit(0).new_scan().plan()
    assert len(empty) == 0
    assert empty.split_min_max("d") == []


def test_split_min_max_skips_trimmed_orc_char_primary_key(tmp_path):
    warehouse = str(tmp_path)
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": warehouse})
    ctx.sql("CREATE SCHEMA paimon.rdb")
    ctx.sql("CREATE TABLE paimon.rdb.t (c CHAR(4) PRIMARY KEY, v INT) WITH ('bucket'='1', 'file.format'='orc')")
    ctx.sql("INSERT INTO paimon.rdb.t VALUES ('AB  ', 1)")
    builder = PaimonCatalog({"warehouse": warehouse}).get_table("rdb.t").new_read_builder()
    plan = builder.new_scan().plan()
    assert plan.split_min_max("c") == [None]
    values = pa.Table.from_batches(builder.new_read().read(plan.splits()))
    assert values["c"].to_pylist() == ["AB"]


def test_split_min_max_skips_non_key_merge_values(tmp_path):
    warehouse = str(tmp_path)
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": warehouse})
    ctx.sql("CREATE SCHEMA paimon.rdb")
    ctx.sql("CREATE TABLE paimon.rdb.t (id INT PRIMARY KEY, v INT) WITH ('bucket'='1')")
    ctx.sql("INSERT INTO paimon.rdb.t VALUES (1, 10), (2, 20)")
    table = PaimonCatalog({"warehouse": warehouse}).get_table("rdb.t")
    plan = table.new_read_builder().new_scan().plan()
    assert plan.split_min_max("id") == [(1, 2)]
    assert plan.split_min_max("v") == [None]


def _make_variant_table_with_data(warehouse):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": warehouse})
    ctx.sql("CREATE SCHEMA paimon.vdb")
    ctx.sql("CREATE TABLE paimon.vdb.t (id INT, payload VARIANT)")
    ctx.sql(
        """
        INSERT INTO paimon.vdb.t
        SELECT 1, parse_json('{"age":27,"ratio":1.25}')
        UNION ALL
        SELECT 2, parse_json('{"age":"32","ratio":"invalid"}')
        """
    )
    return PaimonCatalog({"warehouse": warehouse}).get_table("vdb.t")


def _public_fields(obj):
    return {
        name: getattr(obj, name)
        for name in dir(obj)
        if not name.startswith("_") and not callable(getattr(obj, name))
    }


@pytest.mark.parametrize("limit,split_count", [(None, 1), (0, 0), (1, 1)])
def test_scan_statistics_preserve_normal_planning(limit, split_count):
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        builder = table.new_read_builder()
        if limit is not None:
            builder.with_limit(limit)
        scan = builder.new_scan()
        plan = scan.plan()
        stats = plan.stats()
        assert len(plan.splits()) == split_count
        assert plan.snapshot_id() == 1
        assert stats.manifest_entries_read == (0 if limit == 0 else 1)
        assert stats.final_splits == stats.final_files == split_count
        assert stats.limit == limit
        empty = pickle.loads(pickle.dumps(plan[:0]))
        assert empty.stats().manifest_entries_read == stats.manifest_entries_read
        assert empty.stats().limit == limit
        assert empty.stats().final_splits == empty.stats().splits_after_limit == 0
        assert empty.stats().final_files == empty.stats().planned_data_file_bytes == 0
        if split_count:
            task, = plan.split_by_size(2)
            assert task.stats().to_dict() == stats.to_dict()
        counters = stats.to_dict()
        assert counters == _public_fields(stats)
        assert counters["limit_early_stopped"] is stats.limit_early_stopped
        counters.clear()
        assert stats.to_dict()["limit"] == limit
        if limit == 0:
            assert stats.split_candidates_built == 0
            assert stats.limit_early_stopped
        with pytest.raises(AttributeError):
            stats.manifest_entries_read = 10


@pytest.mark.parametrize("start,entry_count", [(0, 1), (1, 0)])
def test_combined_incremental_scan_statistics(start, entry_count):
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        scan = table.new_read_builder().new_incremental_scan(start, 1)
        plan = scan.plan()
        stats = plan.stats()
        assert plan.snapshot_id() == 1
        assert stats.manifest_entries_read == stats.final_files == entry_count


def _variant_read_type(table, columns, paths, fail_on_error=False):
    fields = []
    by_name = {field.name: field for field in table.schema().fields}
    for name in columns:
        field = by_name[name]
        data_type = field.field_type()
        if name == "payload":
            data_type = {
                "type": "ROW",
                "fields": [
                    {
                        "id": index,
                        "name": str(index),
                        "type": "FLOAT",
                        "description": (
                            "__VARIANT_METADATA%s;%s;UTC"
                            % (path, str(fail_on_error).lower())
                        ),
                    }
                    for index, path in enumerate(paths)
                ],
            }
        fields.append({"id": field.id, "name": name, "type": data_type})
    return json.dumps({"type": "ROW", "fields": fields})


def test_read_builder_chain_exists():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        builder = table.new_read_builder()
        scan = builder.with_projection(["id"]).with_limit(2).new_scan()
        # plan() returns a Plan; deeper assertions are in later tasks.
        plan = scan.plan()
        assert plan is not None


def test_new_read_builder_plan():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        plan = table.new_read_builder().new_scan().plan()
        assert len(plan.splits()) >= 1


def test_with_projection():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        plan = table.new_read_builder().with_projection(["id"]).new_scan().plan()
        assert plan is not None


def test_with_read_type_plain_projection():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        field = next(field for field in table.schema().fields if field.name == "id")
        read_type = json.dumps({
            "type": "ROW",
            "fields": [{
                "id": field.id, "name": field.name,
                "type": field.field_type(),
            }],
        })
        builder = table.new_read_builder().with_read_type(read_type)
        plan = builder.new_scan().plan()
        result = pa.Table.from_batches(builder.new_read().read(plan.splits()))
        assert result.schema.names == ["id"]
        assert sorted(result.column("id").to_pylist()) == [1, 2, 3]


def test_with_read_type_extracts_variant_fields():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_variant_table_with_data(warehouse)
        builder = table.new_read_builder().with_read_type(_variant_read_type(
            table, ["id", "payload"], ["$.ratio", "$.age", "$.missing"]))
        plan = builder.new_scan().plan()
        result = pa.Table.from_batches(builder.new_read().read(plan.splits())).sort_by("id")

        assert result.schema.names == ["id", "payload"]
        assert result.field("payload").type == pa.struct(
            [
                pa.field("0", pa.float32()),
                pa.field("1", pa.float32()),
                pa.field("2", pa.float32()),
            ]
        )
        assert result.column("payload").combine_chunks().to_pylist() == [
            {"0": 1.25, "1": 27.0, "2": None},
            {"0": None, "1": 32.0, "2": None},
        ]


def test_with_read_type_variant_fields_honors_fail_on_error():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_variant_table_with_data(warehouse)
        builder = table.new_read_builder().with_read_type(_variant_read_type(
            table, ["payload"], ["$.ratio"], fail_on_error=True))
        plan = builder.new_scan().plan()
        with pytest.raises(ValueError, match="Cannot cast Variant value to"):
            builder.new_read().read(plan.splits())


def test_with_read_type_variant_float_whitespace_matches_java():
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.vdb")
        ctx.sql("CREATE TABLE paimon.vdb.t (id INT, payload VARIANT)")
        ascii_value = json.dumps({"x": " 1.5 "})
        nbsp_value = json.dumps({"x": "\u00a01.5\u00a0"}, ensure_ascii=False)
        ctx.sql(
            "INSERT INTO paimon.vdb.t "
            "SELECT 1, parse_json('%s') UNION ALL "
            "SELECT 2, parse_json('%s')" % (ascii_value, nbsp_value)
        )
        table = PaimonCatalog({"warehouse": warehouse}).get_table("vdb.t")

        builder = table.new_read_builder().with_read_type(_variant_read_type(
            table, ["id", "payload"], ["$.x"]))
        plan = builder.new_scan().plan()
        result = pa.Table.from_batches(
            builder.new_read().read(plan.splits())
        ).sort_by("id")
        assert result.column("payload").combine_chunks().to_pylist() == [
            {"0": 1.5}, {"0": None},
        ]

        strict = table.new_read_builder().with_read_type(_variant_read_type(
            table, ["payload"], ["$.x"], fail_on_error=True))
        with pytest.raises(ValueError, match="Cannot cast Variant value to"):
            strict.new_read().read(strict.new_scan().plan().splits())


def test_with_read_type_variant_fields_keeps_explicit_null():
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.vdb")
        ctx.sql("CREATE TABLE paimon.vdb.t (id INT, payload VARIANT)")
        ctx.sql("INSERT INTO paimon.vdb.t SELECT 1, parse_json('{\"x\":null}')")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("vdb.t")
        builder = table.new_read_builder().with_read_type(_variant_read_type(
            table, ["payload"], ["$.x"], fail_on_error=True))
        plan = builder.new_scan().plan()
        result = pa.Table.from_batches(builder.new_read().read(plan.splits()))
        assert result.column("payload").combine_chunks().to_pylist() == [{"0": None}]


def test_with_read_type_rejects_invalid_schema():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_variant_table_with_data(warehouse)
        with pytest.raises(ValueError, match="invalid Paimon read type"):
            table.new_read_builder().with_read_type("not JSON")


def test_with_read_type_rejects_unsupported_variant_target():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_variant_table_with_data(warehouse)
        read_type = json.loads(_variant_read_type(table, ["payload"], ["$.age"]))
        read_type["fields"][0]["type"]["fields"][0]["type"] = "INT"
        with pytest.raises(ValueError, match="must be float32"):
            table.new_read_builder().with_read_type(json.dumps(read_type))


def test_with_read_type_replaces_variant_extraction():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_variant_table_with_data(warehouse)
        builder = table.new_read_builder().with_read_type(_variant_read_type(
            table, ["payload"], ["$.age"])).with_read_type(json.dumps({"type": "ROW", "fields": [{
                "id": table.schema().fields[0].id, "name": "id", "type": "INT"}]}))
        plan = builder.new_scan().plan()
        result = pa.Table.from_batches(builder.new_read().read(plan.splits()))
        assert result.schema.names == ["id"]
        assert sorted(result.column("id").to_pylist()) == [1, 2]


def test_with_projection_replaces_read_type():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_variant_table_with_data(warehouse)
        builder = table.new_read_builder().with_read_type(_variant_read_type(
            table, ["payload"], ["$.age"])).with_projection(["id"])
        plan = builder.new_scan().plan()
        result = pa.Table.from_batches(builder.new_read().read(plan.splits()))
        assert result.schema.names == ["id"]


def test_with_limit():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        # limit is a planning hint; assert only that planning succeeds.
        plan = table.new_read_builder().with_limit(1).new_scan().plan()
        assert plan is not None


def test_with_blob_parallelism():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        builder = table.new_read_builder().with_blob_parallelism(2)
        plan = builder.new_scan().plan()
        assert pa.Table.from_batches(
            builder.new_read().read(plan.splits())
        ).num_rows == 3

        with pytest.raises(ValueError, match="must be greater than zero"):
            table.new_read_builder().with_blob_parallelism(0)


def test_balanced_append_shards_share_a_single_file(tmp_path):
    builder = _make_table_with_data(str(tmp_path)).new_read_builder()
    read = builder.new_read()
    parts = []
    for index in range(2):
        scan = builder.new_scan().with_shard(index, 2, balanced=True)
        parts.append(pa.Table.from_batches(read.read(scan.plan()))["id"].to_pylist())
    assert sorted(map(len, parts)) == [1, 2]
    assert parts[0] + parts[1] == [1, 2, 3]


def test_read_options_and_output_columns_are_local_to_each_stream(tmp_path):
    builder = _make_table_with_data(str(tmp_path)).new_read_builder()
    plan = builder.new_scan().plan()
    read = builder.new_read()
    projected = read.read_arrow(plan, include_row_kind=True, blob_parallelism=2)
    projected.project([("same", ["id"]), ("same", ["name"])], row_kind_name="_row_kind")
    assert projected.schema.names == ["_row_kind", "same", "same"]
    plain = read.read_arrow(plan)
    assert plain.schema.names == ["id", "name"]
    with pytest.raises(ValueError, match="leading rowkind"):
        plain.project(None, row_kind_name="_row_kind")
    assert next(plain).column(0).to_pylist() == [1, 2, 3]
    batch = next(projected)
    assert batch.column(0).to_pylist() == ["+I"] * 3
    assert batch.column(1).to_pylist() == [1, 2, 3]
    assert batch.column(2).to_pylist() == ["a", "b", "c"]
    read = builder.with_include_row_kind(True).new_read()
    assert read.read_arrow([], include_row_kind=False).schema.names == ["id", "name"]
    empty = read.read_arrow([]).project(None, row_kind_name="_row_kind")
    assert empty.schema.names == ["_row_kind", "id", "name"]
    with pytest.raises(ValueError, match="path"):
        empty.project([("x", [])])
    with pytest.raises(ValueError, match="must be greater than zero"):
        read.read_arrow([], blob_parallelism=0)


def test_chunk_shuffle_takes_seed_and_chunk_size_before_optional_shard():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        builder = table.new_read_builder().with_projection(["id"])

        scan = builder.new_scan()
        assert scan.with_chunk_shuffle(str(2 ** 70), 2) is scan
        plan = scan.plan()
        for split in plan.splits():
            restored = Split.deserialize(split.serialize())
            assert restored.row_count() == split.row_count()
        chunks = [
            pa.Table.from_batches(builder.new_read().read([split]))
            .column("id").to_pylist()
            for split in plan.splits()
        ]
        assert sorted(value for chunk in chunks for value in chunk) == [1, 2, 3]
        assert all(0 < len(chunk) <= 2 for chunk in chunks)

        sharded = []
        for index in range(2):
            shard = (
                builder.new_scan()
                .with_chunk_shuffle(str(2 ** 70), 2)
                .with_shard(index, 2, balanced=True)
                .plan()
            )
            sharded.extend(
                pa.Table.from_batches(builder.new_read().read([split]))
                .column("id").to_pylist()
                for split in shard.splits()
            )
        assert sharded == chunks

        # Shard is scan-level state, so it may be configured before shuffle.
        before_shuffle = (
            builder.new_scan()
            .with_shard(0, 2)
            .with_chunk_shuffle(str(2 ** 70), 2)
            .plan()
        )
        before_rows = [
            pa.Table.from_batches(builder.new_read().read([split]))
            .column("id").to_pylist()
            for split in before_shuffle.splits()
        ]
        after_rows = [
            pa.Table.from_batches(builder.new_read().read([split]))
            .column("id").to_pylist()
            for split in (
                builder.new_scan()
                .with_chunk_shuffle(str(2 ** 70), 2)
                .with_shard(0, 2)
                .plan()
                .splits()
            )
        ]
        assert before_rows == after_rows

        with pytest.raises(ValueError, match="count must be positive"):
            builder.new_scan().with_shard(0, 0)


@pytest.mark.parametrize("count", [1, 2, 5])
def test_plain_worker_shards_read_each_row_once_before_limit(count):
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        builder = table.new_read_builder().with_projection(["id"])
        snapshot_id = builder.new_scan().plan().snapshot_id()
        seen = set()
        for index in range(count):
            scan = builder.new_scan()
            assert scan.with_shard(index, count) is scan
            plan = scan.plan()
            assert plan.snapshot_id() == snapshot_id
            rows = [
                value
                for split in plan.splits()
                for value in pa.Table.from_batches(builder.new_read().read([split]))
                .column("id").to_pylist()
            ]
            assert len(rows) == len(set(rows))
            assert seen.isdisjoint(rows)
            seen.update(rows)

            limited = table.new_read_builder().with_projection(["id"]).with_limit(1)
            limited_plan = limited.new_scan().with_shard(index, count).plan()
            assert limited_plan.snapshot_id() == snapshot_id
            limited_rows = [
                value
                for split in limited_plan.splits()
                for value in pa.Table.from_batches(limited.new_read().read([split]))
                .column("id").to_pylist()
            ]
            # with_limit is a split-planning hint; the reader can return a
            # complete file. It must still retain this worker's owned rows.
            assert bool(limited_rows) == bool(rows)
            assert set(limited_rows).issubset(rows)
        assert seen == {1, 2, 3}


def test_chunk_shuffle_reads_split_local_ranges_across_files():
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.rdb")
        ctx.sql("CREATE TABLE paimon.rdb.t (id INT)")
        ctx.sql("INSERT INTO paimon.rdb.t VALUES (1), (2)")
        ctx.sql("INSERT INTO paimon.rdb.t VALUES (3), (4)")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("rdb.t")
        builder = table.new_read_builder().with_projection(["id"])
        splits = (
            builder.new_scan()
            .with_chunk_shuffle("7", 3)
            .plan()
            .splits()
        )

        chunks = []
        for split in splits:
            restored = Split.deserialize(split.serialize())
            chunks.append(
                pa.Table.from_batches(builder.new_read().read([restored]))
                .column("id").to_pylist()
            )

        assert sorted(len(chunk) for chunk in chunks) == [1, 3]
        assert sorted(value for chunk in chunks for value in chunk) == [1, 2, 3, 4]


def test_lookup_needs_projectable_global_ids(tmp_path):
    table = _make_append_position_table(str(tmp_path), row_tracking=True)
    split = table.new_read_builder().new_scan().plan().splits()[0]
    index = RowIdReadIndex([split])
    assert index.supports_lookup()
    assert index.position_count() == 3
    assert RowIdReadIndex([]).supports_lookup()
    restore, (raw,) = split.__reduce__()
    payload = json.loads(raw)
    untracked = json.loads(raw)
    del untracked["data_files"][0]["_FIRST_ROW_ID"]
    mixed = [split, restore(json.dumps(untracked).encode())]
    assert not RowIdReadIndex(mixed).supports_lookup()
    payload["query_auth_required"] = True
    for grant in ({}, {"filter": ["id > 0"]}, {"columnMasking": {"value": "NULL"}},
                  {"columnMasking": {"_ROW_ID": "NULL"}}):
        payload["query_auth_response"] = grant
        protected = restore(json.dumps(payload).encode())
        assert protected.auth_result() is not None
        assert not RowIdReadIndex([protected]).supports_lookup()
        assert not RowIdReadIndex(Plan(split.snapshot_id(), [split, protected])).supports_lookup()


def test_index_captured_row_id_selections():
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.rdb")
        ctx.sql("""CREATE TABLE paimon.rdb.de (id INT, name STRING) WITH (
            'row-tracking.enabled' = 'true',
            'data-evolution.enabled' = 'true')""")
        ctx.sql("""INSERT INTO paimon.rdb.de (id, name)
            VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')""")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("rdb.de")
        ids = pa.array([1, 3, 0, 3, 2]).slice(1)
        for selection in (ids, pa.chunked_array([ids[:2], ids[2:2], ids[2:]])):
            request = table.new_read_builder().with_row_ranges(selection)
            stream = request.new_read().read_arrow(request.new_scan().plan())
            assert pa.Table.from_batches(stream, schema=stream.schema).column("id").to_pylist() == [1, 3, 4]
        assert not table.new_read_builder().with_row_ranges(pa.chunked_array([], type=pa.int64())).new_scan().plan()
        with pytest.raises(ValueError, match="null"):
            table.new_read_builder().with_row_ranges(pa.chunked_array([[0], [1, None]]))
        with pytest.raises(TypeError, match="Int64Array"):
            table.new_read_builder().with_row_ranges(pa.chunked_array([], type=pa.int32()))
        assert not table.new_read_builder().with_row_ranges(pa.array([], type=pa.int64())).new_scan().plan()
        with pytest.raises(ValueError, match="null"):
            table.new_read_builder().with_row_ranges(pa.array([0, None]))
        with pytest.raises(TypeError, match="Int64Array"):
            table.new_read_builder().with_row_ranges(pa.array([1], type=pa.int32()))
        builder = table.new_read_builder().with_row_ranges([(0, 0), (2, 3)])
        plan = builder.new_scan().plan()
        splits = plan.splits()
        index = pickle.loads(pickle.dumps(RowIdReadIndex(plan)))
        repeated = Plan(plan.snapshot_id(), splits * 5)
        assert repeated[-1].serialize() == splits[-1].serialize()
        assert [s.serialize() for s in repeated[::-2]] == [s.serialize() for s in (splits * 5)[::-2]]
        assert repeated[:0].snapshot_id() == plan.snapshot_id()
        assert repeated[:0].split_by_size(2) == []
        assert repeated[:0].estimated_size() == 0
        assert len(repeated.split_by_size(len(repeated) + 1)) == len(repeated)
        with pytest.raises(IndexError):
            repeated[len(repeated)]
        with pytest.raises(ValueError, match="positive"):
            repeated.split_by_size(0)
        tasks = pickle.loads(pickle.dumps(repeated.split_by_size(2)))
        assert len(tasks) == 2 and all(task.snapshot_id() == plan.snapshot_id() for task in tasks)
        assert sum(map(len, tasks)) == len(repeated)
        assert sum(task.estimated_size() for task in tasks) == 5 * plan.estimated_size()
        assert sorted(path for task in tasks for path in task.file_paths()) == sorted(plan.file_paths() * 5)
        assert plan.merged_row_count() == 3
        assert index.row_ids_at([1, 0]).equals(RowIdReadIndex(splits).row_ids_at([1, 0]))
        reader = table.new_read_builder().with_projection(["name", "_ROW_ID"]).new_read()
        ids = pa.array([1, 3, 2, 0, 2]).slice(1)
        result = pa.RecordBatchReader.from_stream(reader.read_row_ids(index.select(ids, exact=True), ids)).read_all()
        assert result.to_pydict() == {"name": ["d", "c", "a", "c"], "_ROW_ID": [3, 2, 0, 2]}
        projected = table.new_read_builder().new_read(columns=[("alias", ["name"])])
        assert pa.Table.from_batches(list(projected.read_row_ids(plan, ids))).to_pydict() == {
            "alias": ["d", "c", "a", "c"]}
        chunks = pa.chunked_array([[3, 2], [], [0, 2]], type=pa.int32())
        for request in (chunks, [3, 2, 0, 2]):
            assert projected._read_row_ids(plan, request).to_pydict() == {"alias": ["d", "c", "a", "c"]}
        assert projected._read_row_ids(plan, pa.chunked_array([], type=pa.int64())).num_rows == 0
        with pytest.raises(pa.ArrowInvalid, match="Int64"):
            projected.read_row_ids(plan, pa.array([2**63], type=pa.uint64()))
        with pytest.raises(ValueError, match="null"):
            projected._read_row_ids(plan, pa.array([2, None]))
        with pytest.raises(TypeError, match="integer"):
            projected._read_row_ids(plan, [True])
        assert projected.read_row_ids(plan, ids.slice(0, 0)).schema.names == ["alias"]
        assert list(reader.read_row_ids(plan, ids.slice(0, 0), blob_parallelism=2)) == []
        with pytest.raises(ValueError, match="must be greater than zero"):
            reader.read_row_ids(index.select(ids, exact=True), ids, blob_parallelism=0)
        with pytest.raises(KeyError, match="outside Dataset: 1"):
            index.select(pa.array([0, 1]), exact=True)
        # The captured index contains row 0 but the reader can still filter it out.
        filtered = (table.new_read_builder().with_projection(["name", "_ROW_ID"])
                    .with_filter({"method": "equal", "field": "name", "literals": ["c"]}))
        with pytest.raises(KeyError, match=r"Row IDs not found: \[0\]"):
            filtered.new_read().read_row_ids(plan, pa.array([0, 2, 0]))
        with pytest.raises(KeyError, match="outside Dataset: 9"):
            index.select(pa.array([9, 9]), exact=True)
        with pytest.raises(KeyError, match=r"Row IDs not found: \[9, 0, 1\]"):
            filtered.new_read().read_row_ids(plan, pa.array([9, 0, 1, 2, 9]))
        for projected in (builder, table.new_read_builder().with_projection(["name"])):
            read = projected.new_read()
            expected = pa.RecordBatchReader.from_stream(read.read_arrow(plan)).schema
            selected = pa.RecordBatchReader.from_stream(read.read_row_ids(index.select(ids, exact=True), ids)).read_all()
            assert pa.RecordBatchReader.from_stream(read.read_row_ids(plan, ids)).read_all().equals(selected)
            assert selected.schema.equals(expected, check_metadata=True)
            assert selected["name"].to_pylist() == ["d", "c", "a", "c"]
            assert read.read_row_ids(plan, ids.slice(0, 0)).schema.equals(expected)
        with_kind = table.new_read_builder().with_projection(["id"]).with_include_row_kind(True).new_read()
        selected = pa.RecordBatchReader.from_stream(with_kind.read_row_ids(index.select(ids, exact=True), ids)).read_all()
        assert selected.column_names == ["rowkind", "id"]
        assert selected["id"].to_pylist() == [4, 3, 1, 3]
        explicit = table.new_read_builder().with_read_type(json.dumps({
            "type": "ROW", "fields": [{"name": "_ROW_ID", "id": 42, "type": "BIGINT"}],
        })).new_read()
        batch = pa.RecordBatchReader.from_stream(explicit.read_row_ids(plan, ids)).read_all()
        assert batch.column_names == ["_ROW_ID"]
        assert batch.column(0).to_pylist() == ids.to_pylist()
        assert index.position_count() == 3
        ids = index.row_ids_at([2, 1, 0, 1])
        assert ids.equals(pa.array([3, 2, 0, 2]))
        assert index.row_ids_at([]).equals(pa.array([], type=pa.int64()))
        assert len(index.select(ids)) == len(splits)
        with pytest.raises(IndexError):
            index.row_ids_at([3])
        assert 2 in index and 1 not in index
        assert index.select(pa.array([9, 2, 0, 2]).slice(1), exact=True)
        with pytest.raises(KeyError, match="outside.*1"):
            index.select(pa.array([0, 1, 8]), exact=True)
        with pytest.raises(KeyError, match="outside.*-1"):
            index.select(pa.array([-1]), exact=True)
        assert not index.select(pa.array([], type=pa.int64()), exact=True)
        assert not index.select(pa.array([], type=pa.int64()))
        assert index.select(pa.array([1, 4])).splits() == []
        with pytest.raises(ValueError, match="null"):
            index.select(pa.array([1, None]))

        selected = index.select(pa.array([2, 3, 1, 0, 3]).slice(1))
        assert selected.snapshot_id() is None
        restored = pickle.loads(pickle.dumps(selected))
        assert [s.row_ranges() for s in restored.splits()] == [s.row_ranges() for s in selected.splits()]
        reader = builder.new_read().read_arrow(selected)
        rows = pa.Table.from_batches(reader, schema=reader.schema)
        assert rows.column("id").to_pylist() == [1, 4]
        assert len(index.select(pa.array([2]))) == 1

        assert index.supports_lookup()
        overlap = RowIdReadIndex(splits * 2)
        assert overlap.supports_lookup()
        assert overlap.position_count() is None
        assert len(overlap.select(pa.array([3]))) == 2
        with pytest.raises(IndexError):
            overlap.row_ids_at([0])
        assert RowIdReadIndex([]).position_count() == 0

        # A deletion vector makes the physical row count an unsafe position index.
        cls, (raw,) = splits[0].__reduce__()
        payload = json.loads(raw)
        payload["data_deletion_files"] = [
            {"path": "dv/idx-0", "offset": 4, "length": 20, "cardinality": 1}
        ] + [None] * (len(payload["data_files"]) - 1)
        deleted = RowIdReadIndex(Plan(plan.snapshot_id(), [cls(json.dumps(payload).encode())]))
        restored = pickle.loads(pickle.dumps(deleted))
        assert restored.supports_lookup()
        assert restored.position_count() is None


def test_indexed_read_checks_membership_before_opening_data_files(tmp_path):
    table = _make_append_position_table(str(tmp_path), row_tracking=True)
    builder = table.new_read_builder().with_projection(["id", "_ROW_ID"])
    plan = builder.new_scan().plan()
    index = RowIdReadIndex(plan)
    assert 0 in index and 9 not in index
    files = list(tmp_path.rglob("*.parquet"))
    assert files
    for path in files:
        path.rename(path.with_suffix(".hidden"))
    with pytest.raises(KeyError, match="outside Dataset: 9"):
        index.select(pa.array([0, 9]), exact=True)


def test_row_id_gather_reads_only_the_supplied_plan(tmp_path):
    table = _make_append_position_table(str(tmp_path), row_tracking=True)
    builder = table.new_read_builder().with_projection(["id"])
    plan = builder.new_scan().plan()
    reader = builder.new_read()
    ids = pa.array([0, 0])
    index = RowIdReadIndex(plan)
    with pytest.raises(TypeError):
        reader.read_row_ids(index, ids)
    with pytest.raises(ValueError, match="null"):
        reader.read_row_ids(plan, pa.array([0, None]))
    with pytest.raises(RuntimeError, match="Duplicate"):
        reader.read_row_ids(Plan(plan.snapshot_id(), plan.splits() * 2), ids)
    with pytest.raises(KeyError, match=r"Row IDs not found: \[0\]"):
        reader.read_row_ids(plan[:0], ids)
    assert pa.RecordBatchReader.from_stream(reader.read_row_ids(index.select(ids), ids)).read_all().num_rows == 2


def test_with_row_ranges():
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.rdb")
        ctx.sql("""CREATE TABLE paimon.rdb.de (id INT, name STRING) WITH (
            'row-tracking.enabled' = 'true',
            'data-evolution.enabled' = 'true')""")
        ctx.sql("""INSERT INTO paimon.rdb.de (id, name)
            VALUES (1, 'a'), (2, 'b'), (3, 'c')""")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("rdb.de")
        reader = table.new_read_builder().new_read()
        scan = table.new_read_builder().new_scan()
        ids = pa.chunked_array([[2, 0], [0]], type=pa.int64())
        assert scan.with_row_ranges(ids) is scan
        with pytest.raises(ValueError):
            scan.with_row_ranges([(0, 1), (2, 1)])
        assert reader.to_arrow(scan.plan())["id"].to_pylist() == [1, 3]
        assert scan.with_row_ranges([]).plan().splits() == []
        builder = table.new_read_builder().with_row_ranges([(0, 1)])
        plan = builder.new_scan().plan()
        batches = builder.new_read().read(plan.splits())
        assert pa.Table.from_batches(batches).column("id").to_pylist() == [1, 2]

        restored_splits = [pickle.loads(pickle.dumps(split)) for split in plan.splits()]
        restored_batches = builder.new_read().read(restored_splits)
        assert pa.Table.from_batches(restored_batches).column("id").to_pylist() == [1, 2]

        empty_builder = table.new_read_builder().with_row_ranges([])
        empty_plan = empty_builder.new_scan().plan()
        assert empty_plan.splits() == []
        assert empty_builder.new_read().read(empty_plan.splits()) == []
        assert empty_plan.snapshot_id() == 1

        with pytest.raises(ValueError, match="start 2 exceeds end 1"):
            table.new_read_builder().with_row_ranges([(2, 1)])


@pytest.mark.parametrize("data_evolution", [False, True])
@pytest.mark.parametrize("case_sensitive", [False, True])
def test_row_id_filter_with_projection_and_data_predicate(data_evolution, case_sensitive):
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.rid")
        options = "'row-tracking.enabled' = 'true'"
        if data_evolution:
            options += ", 'data-evolution.enabled' = 'true'"
        ctx.sql(f"CREATE TABLE paimon.rid.t (id INT, name STRING) WITH ({options})")
        ctx.sql("INSERT INTO paimon.rid.t (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("rid.t")
        builder = table.new_read_builder().with_case_sensitive(case_sensitive)
        builder.with_projection(["name", "_ROW_ID"])
        row_id_field = "_ROW_ID" if case_sensitive else "_row_id"
        builder.with_filter({"method": "and", "children": [
            {"method": "equal", "field": row_id_field, "literals": [1]},
            {"method": "equal", "field": "id", "literals": [2]},
        ]})
        rows = pa.Table.from_batches(builder.new_read().read(
            builder.new_scan().plan().splits()))
        assert rows.to_pylist() == [{"name": "b", "_ROW_ID": 1}]


@pytest.mark.parametrize("user_field", ["_row_id", "_sequence_number"])
@pytest.mark.parametrize("uppercase", [False, True])
def test_case_insensitive_filter_uses_untracked_user_column(user_field, uppercase):
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.realrowid")
        ctx.sql(f"CREATE TABLE paimon.realrowid.t ({user_field} BIGINT, id INT)")
        ctx.sql("INSERT INTO paimon.realrowid.t VALUES (11, 1), (22, 2)")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("realrowid.t")
        builder = table.new_read_builder().with_case_sensitive(False)
        # Projection and predicate resolution must use the same available
        # fields. Untracked append tables have no virtual tracking columns.
        field = user_field.upper() if uppercase else user_field
        builder.with_projection([field, "id"])
        builder.with_filter({
            "method": "equal", "field": field, "literals": [22],
        })
        batches = builder.new_read().read(builder.new_scan().plan().splits())
        assert pa.Table.from_batches(batches).to_pylist() == [{user_field: 22, "id": 2}]


@pytest.mark.parametrize("user_field", ["_row_id", "_sequence_number"])
@pytest.mark.parametrize("uppercase", [False, True])
def test_case_insensitive_tracking_metadata_collision_is_ambiguous(user_field, uppercase):
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.trackingcollision")
        ctx.sql(f"""CREATE TABLE paimon.trackingcollision.t ({user_field} BIGINT, id INT)
            WITH ('row-tracking.enabled' = 'true')""")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("trackingcollision.t")
        builder = table.new_read_builder().with_case_sensitive(False)
        field = user_field.upper() if uppercase else user_field
        with pytest.raises(ValueError, match="Ambiguous"):
            builder.with_filter({"method": "equal", "field": field, "literals": [22]})
        with pytest.raises(ValueError, match="Ambiguous"):
            builder.with_projection([field]).new_read().read([])


def test_primary_key_sequence_metadata_does_not_require_row_tracking():
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.pksequence")
        ctx.sql("""CREATE TABLE paimon.pksequence.t (id INT, v INT, PRIMARY KEY (id))
            WITH ('bucket' = '1', 'row-tracking.enabled' = 'false')""")
        ctx.sql("INSERT INTO paimon.pksequence.t VALUES (1, 11), (2, 22)")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("pksequence.t")
        builder = table.new_read_builder().with_case_sensitive(False)
        split = builder.new_scan().plan().splits()[0]
        assert split.row_count() == 2
        assert split.merged_row_count() == 2  # One raw-convertible file.
        builder.with_projection(["id", "_sequence_number"])
        builder.with_filter({"method": "equal", "field": "_sequence_number", "literals": [1]})
        result = pa.Table.from_batches(builder.new_read().read(builder.new_scan().plan().splits()))
        assert result.to_pylist() == [{"id": 2, "_SEQUENCE_NUMBER": 1}]
        ctx.sql("INSERT INTO paimon.pksequence.t VALUES (1, 33)")
        plan = table.new_read_builder().new_scan().plan()
        assert plan.row_count_upper_bound() == 3
        assert plan.merged_row_count() is None
        assert plan[:0].row_count_upper_bound() == 0
        overlap = plan.splits()[0]
        assert overlap.row_count() == 3
        assert overlap.merged_row_count() is None


def test_row_tracking_append_row_ranges_keep_global_row_ids():
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.rdb")
        ctx.sql("""CREATE TABLE paimon.rdb.tracked (id INT, pt STRING)
            PARTITIONED BY (pt) WITH ('row-tracking.enabled' = 'true')""")
        ctx.sql("""INSERT INTO paimon.rdb.tracked VALUES
            (1, 'a'), (2, 'a'), (3, 'a')""")
        ctx.sql("""INSERT INTO paimon.rdb.tracked VALUES
            (4, 'b'), (5, 'b'), (6, 'b')""")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("rdb.tracked")
        plan = table.new_read_builder().new_scan().plan(all_files=True)
        assert [(lo, hi) for lo, hi, _ in RowIdPlan(plan).groups()] == [(0, 2), (3, 5)]
        selected = table.new_read_builder().with_partition_filter(spec={"pt": "b"}).new_scan()
        assert [(lo, hi) for lo, hi, _ in RowIdPlan(selected.plan(all_files=True)).groups()] == [(3, 5)]
        builder = table.new_read_builder().with_row_ranges([(3, 4)])

        plan = builder.new_scan().plan()
        rows = pa.Table.from_batches(builder.new_read().read(plan.splits()))

        assert rows.column("id").to_pylist() == [4, 5]

        ids = pa.array([1, 5, 3, 3, 0, 8], type=pa.int64()).slice(1)
        selected = table.new_read_builder().with_projection(["id", "_ROW_ID"]).with_row_ranges(ids)
        selected.with_filter({"method": "greaterThan", "field": "id", "literals": [1]})
        plan = pickle.loads(pickle.dumps(selected.new_scan().plan()))
        rows = pa.Table.from_batches(selected.new_read().read(plan))
        assert rows.to_pydict() == {"id": [4, 6], "_ROW_ID": [3, 5]}
        assert not selected.with_row_ranges(pa.array([], type=pa.int64())).new_scan().plan()

        chunk_builder = table.new_read_builder().with_projection(["id"])
        chunks = (
            chunk_builder.new_scan()
            .with_chunk_shuffle("7", 2)
            .plan()
            .splits()
        )
        chunk_rows = [
            pa.Table.from_batches(chunk_builder.new_read().read([split]))
            .column("id").to_pylist()
            for split in chunks
        ]
        assert all(0 < len(values) <= 2 for values in chunk_rows)
        assert sorted(value for values in chunk_rows for value in values) == [
            1, 2, 3, 4, 5, 6,
        ]


def test_format_table_rejects_row_ranges():
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.rdb")
        ctx.sql("""CREATE TABLE paimon.rdb.ft (id INT) WITH (
            'type' = 'format-table',
            'file.format' = 'parquet')""")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("rdb.ft")

        with pytest.raises(NotImplementedError, match="not supported for format tables"):
            table.new_read_builder().with_row_ranges([]).new_scan().plan()


@pytest.mark.parametrize("predicate, expected", [
    ({"method": "alwaysFalse"}, []),
    ({"method": "notLike", "field": "p", "literals": ["a%"]}, [2]),
    ({"method": "or", "children": [
        {"method": "notLike", "field": "p", "literals": ["a%"]},
        {"method": "isNaN", "field": "score"},
    ]}, [1, 2, 5]),
])
def test_partitioned_format_table_filters_independent_splits(tmp_path, predicate, expected):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.rdb")
    ctx.sql("CREATE TABLE paimon.rdb.ft (id INT, p STRING, score DOUBLE) PARTITIONED BY (p) "
            "WITH ('type'='format-table', 'file.format'='parquet')")
    ctx.sql("INSERT INTO paimon.rdb.ft VALUES "
            "(1, 'aa', CAST('NaN' AS DOUBLE)), (2, 'bb', 0.0), (3, 'aa', NULL), "
            "(4, NULL, 0.0), (5, NULL, CAST('NaN' AS DOUBLE))")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("rdb.ft")
    all_splits = table.new_read_builder().new_scan().plan().splits()
    builder = table.new_read_builder().with_filter(predicate).with_projection(["id"])
    for splits in (builder.new_scan().plan().splits(), all_splits):
        batches = builder.new_read().read(splits)
        assert sorted(i for batch in batches for i in batch.column(0).to_pylist()) == expected


def test_plan_len():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        plan = table.new_read_builder().new_scan().plan()
        assert len(plan) == len(plan.splits())


def test_plan_without_filter_succeeds():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        plan = table.new_read_builder().new_scan().plan()
        assert len(plan.splits()) >= 1


def test_output_projection_is_applied_after_filtering():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        builder = table.new_read_builder().with_filter(
            {"method": "equal", "field": "name", "literals": ["a"]})
        splits = builder.new_scan().plan().splits()
        schema = pa.schema([("a", pa.int32()), ("again", pa.int32())])
        read = builder.new_read()
        source = read.read_arrow(splits)
        reader = source.project(columns=[("a", ["id"]), ("again", ["id"])])
        assert reader is source and reader.schema == schema
        assert reader.schema.field("a").metadata == reader.schema.field("again").metadata
        batch = next(reader)
        assert batch.schema == reader.schema == schema
        assert batch.to_pylist() == [{"a": 1, "again": 1}]
        assert next(read.read_arrow(splits).project([])).num_rows == 1
        repeated = next(read.read_arrow(splits).project([("name", ["name"])] * 2))
        assert repeated.schema.names == ["name", "name"]
        assert repeated.column(0).to_pylist() == repeated.column(1).to_pylist() == ["a"]
        other = read.read_arrow(splits)
        for invalid in ([("x", [0])], ["id"], [("alias", "name")], {"alias": "name"}):
            with pytest.raises(TypeError):
                other.project(invalid)
        with pytest.raises(ValueError, match="path"):
            other.project([("alias", [])])
        other.project([("alias", ["name"])]).close()
        assert other.read_next_batch() is None
        assert read.read(splits)[0].schema.names == ["id", "name"]


@pytest.mark.parametrize("row_kind", [False, True])
def test_table_reader_schema_precedes_batches_and_survives_empty_plans(tmp_path, row_kind):
    table = _make_table_with_data(str(tmp_path))
    builder = table.new_read_builder().with_include_row_kind(row_kind)
    plan = builder.new_scan().plan()
    read = builder.new_read()
    reader = read.read_arrow(plan)
    schema = reader.schema
    assert schema.names == (["rowkind"] if row_kind else []) + ["id", "name"]
    assert schema.field("id").metadata[b"PARQUET:field_id"] == b"0"
    assert next(reader).schema.equals(schema, check_metadata=True)
    reader.close()
    for empty in (read.read_arrow([]), builder.with_limit(0).new_read().read_arrow(plan)):
        assert empty.schema.equals(schema, check_metadata=True)
        empty.project([("name", ["name"])] * 2)
        assert empty.schema.names == ["name", "name"]
        assert list(empty) == []


def test_output_projection_nested_row_and_map(tmp_path):
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.create_database("d")
    catalog.create_table("d.t", json.dumps({"fields": [
        {"id": 0, "name": "r", "type": {"type": "ROW", "fields": [
            {"id": 1, "name": "m", "type": {"type": "MAP", "key": "STRING NOT NULL", "value": "INT"}}
        ]}}
    ], "partitionKeys": [], "primaryKeys": [], "options": {}}))
    table = catalog.get_table("d.t")
    write = table.new_batch_write_builder()
    writer = write.new_write()
    try:
        dtype = pa.struct([("m", pa.map_(pa.string(), pa.int32()))])
        values = pa.array([{"m": [("k", 3), ("k", 5)]}, None, {"m": []}], dtype)
        writer.write_arrow(pa.record_batch({"r": values}))
        write.new_commit().commit(writer.prepare_commit())
    finally:
        writer.close()
    builder = table.new_read_builder()
    splits = builder.new_scan().plan().splits()
    reader = builder.new_read().read_arrow(splits).project([("v", ["r", "m", "k"])])
    assert reader.schema == pa.schema([("v", pa.int32())])
    batch = next(reader)
    assert batch.schema == pa.schema([("v", pa.int32())])
    assert batch.column(0).to_pylist() == [3, None, None]


def test_filtered_plan_preserves_snapshot_and_projection():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_string_table(warehouse)
        builder = table.new_read_builder().with_projection(["id"]).with_filter(
            {"method": "startsWith", "field": "name", "literals": ["ap"]})
        plan = builder.new_scan().plan()
        assert plan.snapshot_id() == 2
        assert len(plan.splits()) == 1
        assert _read_ids(builder) == [1, 2]


def test_plan_preserves_empty_snapshot_and_zero_limit():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        plan = table.new_read_builder().with_limit(0).new_scan().plan()
        assert plan.splits() == []
        assert plan.snapshot_id() == 1

        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE TABLE paimon.rdb.empty (id INT)")
        empty = PaimonCatalog({"warehouse": warehouse}).get_table("rdb.empty")
        plan = empty.new_read_builder().new_scan().plan()
        assert plan.splits() == []
        assert plan.snapshot_id() is None


def test_split_pickle_roundtrip():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        splits = table.new_read_builder().new_scan().plan().splits()
        assert len(splits) >= 1
        split = splits[0]
        restored = pickle.loads(pickle.dumps(split))
        assert restored.row_count() == split.row_count()
        assert restored.merged_row_count() == split.merged_row_count() == 3


def test_split_wire_roundtrip_reads_same_rows():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        builder = table.new_read_builder()
        split = builder.new_scan().plan().splits()[0]

        restored = Split.deserialize(split.serialize())

        assert restored.row_count() == split.row_count()
        original = pa.Table.from_batches(builder.new_read().read([split]))
        roundtrip = pa.Table.from_batches(builder.new_read().read([restored]))
        assert roundtrip.equals(original)


def test_indexed_split_wire_roundtrip_preserves_row_ranges():
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.rdb")
        ctx.sql("""CREATE TABLE paimon.rdb.de (id INT, name STRING) WITH (
            'row-tracking.enabled' = 'true',
            'data-evolution.enabled' = 'true')""")
        ctx.sql("""INSERT INTO paimon.rdb.de (id, name)
            VALUES (1, 'a'), (2, 'b'), (3, 'c')""")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("rdb.de")
        builder = table.new_read_builder().with_row_ranges([(1, 1)])
        split = builder.new_scan().plan().splits()[0]

        restored = Split.deserialize(split.serialize())
        rows = pa.Table.from_batches(builder.new_read().read([restored]))

        assert restored.row_count() == 1
        assert restored.merged_row_count() == 1
        assert rows.column("id").to_pylist() == [2]


@pytest.mark.parametrize("payload, message", [
    (b"", "buffer underrun"),
    (b"not-a-split", "magic"),
])
def test_split_wire_deserialize_rejects_malformed_input(payload, message):
    with pytest.raises(ValueError, match=message):
        Split.deserialize(payload)


def _make_partitioned_table(warehouse):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": warehouse})
    ctx.sql("CREATE SCHEMA paimon.pdb")
    ctx.sql("CREATE TABLE paimon.pdb.pt (dt STRING, id INT) PARTITIONED BY (dt)")
    ctx.sql("INSERT INTO paimon.pdb.pt VALUES ('p1', 1), ('p1', 2), ('p2', 3), ('p3', 4)")
    catalog = PaimonCatalog({"warehouse": warehouse})
    return catalog.get_table("pdb.pt")


def test_partition_spec_uses_typed_values_and_the_default_name(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.pdb")
    ctx.sql("CREATE TABLE paimon.pdb.spec (pt BOOLEAN, id INT) PARTITIONED BY (pt)")
    ctx.sql("INSERT INTO paimon.pdb.spec VALUES (false, 1), (NULL, 2)")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("pdb.spec")
    builder = table.new_read_builder().with_projection(["id"])
    for value, ids in [("__DEFAULT_PARTITION__", [2]), (None, [2]), ("false", [1]), (False, [1])]:
        builder.with_partition_filter(spec={"pt": value})
        assert _read_partition_ids(builder, builder.new_scan().plan()) == ids
    with pytest.raises(ValueError, match="not a partition column"):
        builder.with_partition_filter(spec={"id": 2})
    predicate = {"method": "isNull", "field": "pt"}
    with pytest.raises(ValueError, match="either predicate or spec"):
        builder.with_partition_filter(predicate, spec={"pt": False})
    assert _read_partition_ids(builder, builder.new_scan().plan()) == [1]
    assert builder.with_partition_filter(predicate) is builder
    assert _read_partition_ids(builder, builder.new_scan().plan()) == [2]
    builder.with_partition_filter(spec={})
    assert _read_partition_ids(builder, builder.new_scan().plan()) == [1, 2]


def test_filter_equal_converts_and_plans():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        plan = table.new_read_builder().with_filter(
            {"method": "equal", "field": "id", "literals": [1]}).new_scan().plan()
        assert plan is not None


def test_filter_prunes_partition_splits():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_partitioned_table(warehouse)
        unfiltered = len(table.new_read_builder().new_scan().plan().splits())
        filtered = len(table.new_read_builder().with_filter(
            {"method": "equal", "field": "dt", "literals": ["p1"]}).new_scan().plan().splits())
        assert filtered < unfiltered


def test_filter_and_or_compound():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        pred = {"method": "and", "children": [
            {"method": "greaterOrEqual", "field": "id", "literals": [1]},
            {"method": "lessThan", "field": "id", "literals": [99]},
        ]}
        assert table.new_read_builder().with_filter(pred).new_scan().plan() is not None


def test_filter_in_notin():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        b = table.new_read_builder()
        assert b.with_filter({"method": "in", "field": "id", "literals": [1, 2]}).new_scan().plan() is not None
        # Fresh builder for notIn (with_filter overwrites; avoid relying on overwrite here).
        b2 = table.new_read_builder()
        assert b2.with_filter({"method": "notIn", "field": "id", "literals": [1, 2]}).new_scan().plan() is not None


def test_filter_isnull_isnotnull():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        b = table.new_read_builder()
        assert b.with_filter({"method": "isNotNull", "field": "name", "literals": []}).new_scan().plan() is not None
        b2 = table.new_read_builder()
        assert b2.with_filter({"method": "isNull", "field": "name", "literals": []}).new_scan().plan() is not None


def test_filter_null_check_with_literals_raises():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        b = table.new_read_builder()
        with pytest.raises(ValueError):
            b.with_filter({"method": "isNull", "field": "name", "literals": [1]})
        with pytest.raises(ValueError):
            b.with_filter({"method": "isNotNull", "field": "name", "literals": [1]})
        # Valid empty/missing cases still succeed.
        assert b.with_filter(
            {"method": "isNull", "field": "name", "literals": []}).new_scan().plan() is not None
        assert b.with_filter(
            {"method": "isNull", "field": "name"}).new_scan().plan() is not None


def test_filter_bool_literal_converts():
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.bdb")
        ctx.sql("CREATE TABLE paimon.bdb.bt (id INT, flag BOOLEAN)")
        ctx.sql("INSERT INTO paimon.bdb.bt VALUES (1, true), (2, false)")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("bdb.bt")
        plan = table.new_read_builder().with_filter(
            {"method": "equal", "field": "flag", "literals": [True]}).new_scan().plan()
        assert plan is not None


def test_filter_unsupported_operator_raises():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        with pytest.raises(NotImplementedError):
            table.new_read_builder().with_filter(
                {"method": "not", "field": "name", "literals": ["x"]})


def test_filter_unsupported_operator_precedes_shape_errors():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        b = table.new_read_builder()
        # 'not' with no field -> NotImplementedError, not ValueError about missing field
        with pytest.raises(NotImplementedError):
            b.with_filter({"method": "not", "children": []})


def _make_string_table(warehouse):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": warehouse})
    ctx.sql("CREATE SCHEMA paimon.sdb")
    ctx.sql("CREATE TABLE paimon.sdb.st (id INT, name STRING)")
    # Two separate INSERTs -> two files, so file stats can prune per-file.
    ctx.sql("INSERT INTO paimon.sdb.st VALUES (1, 'apple'), (2, 'apricot')")
    ctx.sql("INSERT INTO paimon.sdb.st VALUES (3, 'banana'), (4, 'cherry')")
    return PaimonCatalog({"warehouse": warehouse}).get_table("sdb.st")


def _read_ids(builder):
    splits = builder.new_scan().plan().splits()
    batches = builder.new_read().read(splits)
    if not batches:
        return []
    return sorted(pa.Table.from_batches(batches).column("id").to_pylist())


def test_filter_starts_with_prunes_and_reads():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_string_table(warehouse)
        b = table.new_read_builder().with_filter(
            {"method": "startsWith", "field": "name", "literals": ["ap"]})
        assert len(b.new_scan().plan().splits()) == 1
        assert _read_ids(b) == [1, 2]


def test_filter_ends_with_reads_matching_rows():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_string_table(warehouse)
        b = table.new_read_builder().with_filter(
            {"method": "endsWith", "field": "name", "literals": ["y"]})
        assert _read_ids(b) == [4]


def test_filter_contains_reads_matching_rows():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_string_table(warehouse)
        b = table.new_read_builder().with_filter(
            {"method": "contains", "field": "name", "literals": ["an"]})
        assert _read_ids(b) == [3]


def test_filter_like_prefix_reads_matching_rows():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_string_table(warehouse)
        b = table.new_read_builder().with_filter(
            {"method": "like", "field": "name", "literals": ["ap%"]})
        assert _read_ids(b) == [1, 2]


@pytest.mark.parametrize("score_type", ["FLOAT", "DOUBLE"])
def test_filter_nan_negated_like_and_constants(score_type):
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.nan_db")
        ctx.sql(f"CREATE TABLE paimon.nan_db.t (id INT, name STRING, score {score_type})")
        ctx.sql("INSERT INTO paimon.nan_db.t VALUES "
                "(1, 'apple', 0.0), (2, NULL, NULL), (3, 'other', CAST('NaN' AS DOUBLE))")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("nan_db.t")
        for predicate, expected in [
            ({"method": "alwaysTrue"}, [1, 2, 3]),
            ({"method": "alwaysFalse"}, []),
            ({"method": "isNaN", "field": "score"}, [3]),
            ({"method": "isNaN", "field": "name"}, []),
            ({"method": "notLike", "field": "name", "literals": ["a%"]}, [3]),
            ({"method": "notLike", "field": "name", "literals": ["o_her"]}, [1]),
        ]:
            builder = table.new_read_builder().with_filter(predicate).with_projection(["id"])
            assert _read_ids(builder) == expected


def test_filter_like_residual_pattern_reads_matching_rows():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_string_table(warehouse)
        # '_' single-char wildcard is not rewritten; exercises the Like evaluator.
        b = table.new_read_builder().with_filter(
            {"method": "like", "field": "name", "literals": ["b_nana"]})
        assert _read_ids(b) == [3]


def test_filter_like_escape_literal():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_string_table(warehouse)
        b = table.new_read_builder()
        # Optional second literal is the ESCAPE character; only '\\' is accepted.
        assert b.with_filter(
            {"method": "like", "field": "name",
             "literals": ["100\\%%", "\\"]}).new_scan().plan() is not None
        with pytest.raises(ValueError):
            b.with_filter(
                {"method": "like", "field": "name", "literals": ["100!%%", "!"]})
        with pytest.raises(ValueError):
            b.with_filter(
                {"method": "like", "field": "name", "literals": ["a%", "ab"]})


@pytest.mark.parametrize("method", ["like", "notLike"])
@pytest.mark.parametrize("pattern, position", [(r"x\q", 1), ("xx\\", 2), (r"雪\%a\q", 4)])
def test_filter_like_rejects_invalid_escapes(tmp_path, method, pattern, position):
    table = _make_string_table(str(tmp_path))
    with pytest.raises(ValueError, match=rf"Invalid escape sequence .* at position {position}$"):
        table.new_read_builder().with_filter(
            {"method": method, "field": "name", "literals": [pattern]})


def test_filter_string_op_on_non_string_column_raises():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_string_table(warehouse)
        b = table.new_read_builder()
        for method in ["startsWith", "endsWith", "contains", "like"]:
            with pytest.raises(ValueError):
                b.with_filter({"method": method, "field": "id", "literals": ["a"]})


def _make_binary_table(warehouse):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": warehouse})
    ctx.sql("CREATE SCHEMA paimon.bdb")
    ctx.sql("CREATE TABLE paimon.bdb.bt (id INT, payload BYTEA)")
    # Separate commits yield disjoint id statistics. Binary values include empty
    # and non-UTF-8 values whose byte ordering must survive literal conversion.
    ctx.sql("INSERT INTO paimon.bdb.bt VALUES (1, X''), (2, X'00')")
    ctx.sql("INSERT INTO paimon.bdb.bt VALUES (3, X'80'), (4, X'FF00')")
    return PaimonCatalog({"warehouse": warehouse}).get_table("bdb.bt")


@pytest.mark.parametrize("method,literals,expected_ids", [
    ("equal", [b""], [1]),
    ("equal", [b"\xff\x00"], [4]),
    ("equal", [bytearray(b"\x80")], [3]),
    ("lessThan", [b"\x80"], [1, 2]),
    ("greaterOrEqual", [b"\x80"], [3, 4]),
    ("in", [b"\x80", b"\xff\x00"], [3, 4]),
])
def test_filter_binary_literal_prunes_and_reads(method, literals, expected_ids):
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_binary_table(warehouse)
        unfiltered = table.new_read_builder().new_scan().plan().splits()
        predicate = {"method": method, "field": "payload", "literals": literals}
        builder = table.new_read_builder().with_filter(predicate)
        assert _read_ids(builder) == expected_ids

        # The writer emits null counts but no min/max for binary fields. Adding
        # a binary leaf must still allow another AND child to prune using stats.
        id_method = "lessThan" if expected_ids[-1] < 3 else "greaterOrEqual"
        builder = table.new_read_builder().with_filter({"method": "and", "children": [
            predicate, {"method": id_method, "field": "id", "literals": [3]},
        ]})
        splits = builder.new_scan().plan().splits()
        assert sum(s.row_count() for s in splits) < sum(s.row_count() for s in unfiltered)
        batches = builder.new_read().read(splits)
        assert sorted(pa.Table.from_batches(batches).column("id").to_pylist()) == expected_ids


@pytest.mark.parametrize("literal", [0, "00", [0]])
def test_filter_binary_literal_rejects_other_types(literal):
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_binary_table(warehouse)
        with pytest.raises(ValueError, match="bytes or bytearray"):
            table.new_read_builder().with_filter(
                {"method": "equal", "field": "payload", "literals": [literal]})


def test_blob_predicate_with_limit_reads_matching_payload():
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.blobpred")
        ctx.sql("""CREATE TABLE paimon.blobpred.t (id INT, payload BLOB) WITH (
            'row-tracking.enabled' = 'true',
            'data-evolution.enabled' = 'true')""")
        ctx.sql("""INSERT INTO paimon.blobpred.t (id, payload) VALUES
            (1, X'01'), (2, X'02'), (3, X'03')""")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("blobpred.t")
        builder = table.new_read_builder().with_limit(1).with_filter({
            "method": "equal", "field": "payload", "literals": [b"\x02"],
        })
        batches = builder.new_read().read(builder.new_scan().plan().splits())
        assert pa.Table.from_batches(batches).to_pylist() == [
            {"id": 2, "payload": b"\x02"}]

        with pytest.raises(ValueError, match="bytes or bytearray"):
            table.new_read_builder().with_filter({
                "method": "equal", "field": "payload", "literals": ["02"],
            })


def test_empty_plan_preserves_snapshot_id():
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.edb")
        ctx.sql("CREATE TABLE paimon.edb.t (id INT)")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("edb.t")
        empty = table.new_read_builder().new_scan().plan()
        assert empty.splits() == []
        assert empty.snapshot_id() is None

        ctx.sql("INSERT INTO paimon.edb.t VALUES (1)")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("edb.t")
        full = table.new_read_builder().new_scan().plan()
        filtered = table.new_read_builder().with_filter(
            {"method": "equal", "field": "id", "literals": [99]}).new_scan().plan()
        assert full.snapshot_id() == 1
        assert filtered.splits() == []
        assert filtered.snapshot_id() == 1

        ctx.sql("INSERT INTO paimon.edb.t VALUES (2)")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("edb.t")
        travelled = table.new_read_builder({"scan.snapshot-id": "1"}).with_filter(
            {"method": "equal", "field": "id", "literals": [99]}).new_scan().plan()
        assert travelled.splits() == []
        assert travelled.snapshot_id() == 1
        assert table.new_read_builder().new_scan().plan().snapshot_id() == 2


def _make_temporal_table(warehouse):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": warehouse})
    ctx.sql("CREATE SCHEMA paimon.tmp")
    ctx.sql(
        "CREATE TABLE paimon.tmp.tt (id INT, d DATE, ts TIMESTAMP, dec DECIMAL(10, 2))")
    # Two separate INSERTs -> two files, so file stats can prune per-file.
    ctx.sql(
        "INSERT INTO paimon.tmp.tt VALUES "
        "(1, DATE '2024-01-01', TIMESTAMP '2024-01-01 00:00:00', 12.34)")
    ctx.sql(
        "INSERT INTO paimon.tmp.tt VALUES "
        "(2, DATE '2024-06-15', TIMESTAMP '2024-06-15 12:30:00', 56.78)")
    return PaimonCatalog({"warehouse": warehouse}).get_table("tmp.tt")


def test_filter_date_literal_prunes_and_reads():
    import datetime

    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_temporal_table(warehouse)
        b = table.new_read_builder().with_filter(
            {"method": "equal", "field": "d", "literals": [datetime.date(2024, 1, 1)]})
        splits = b.new_scan().plan().splits()
        assert len(splits) == 1
        t = pa.Table.from_batches(b.new_read().read(splits))
        assert t.column("id").to_pylist() == [1]


def test_filter_timestamp_literal_prunes_and_reads():
    import datetime

    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_temporal_table(warehouse)
        b = table.new_read_builder().with_filter(
            {"method": "greaterThan", "field": "ts",
             "literals": [datetime.datetime(2024, 3, 1, 0, 0, 0)]})
        splits = b.new_scan().plan().splits()
        assert len(splits) == 1
        t = pa.Table.from_batches(b.new_read().read(splits))
        assert t.column("id").to_pylist() == [2]


def test_filter_timestamp_text_preserves_nanoseconds(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.tmp")
    ctx.sql("CREATE TABLE paimon.tmp.t (id INT, ts TIMESTAMP(9))")
    ctx.sql("INSERT INTO paimon.tmp.t VALUES "
            "(1, TIMESTAMP '1969-12-31 23:59:59.999999998'), "
            "(2, TIMESTAMP '1969-12-31 23:59:59.999999999')")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("tmp.t")
    builder = table.new_read_builder().with_projection(["id"])
    literal = "1969-12-31 23:59:59.999999999"
    builder.with_filter({"method": "equal", "field": "ts", "literals": [literal]})
    batch, = builder.new_read().read(builder.new_scan().plan().splits())
    assert batch.to_pydict() == {"id": [2]}
    for invalid in [literal + "Z", literal + "9", "bad"]:
        with pytest.raises(ValueError, match="timestamp"):
            builder.with_filter({"method": "equal", "field": "ts", "literals": [invalid]})


def test_filter_timestamp_rejects_aware_datetime():
    import datetime

    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_temporal_table(warehouse)
        aware = datetime.datetime(2024, 3, 1, tzinfo=datetime.timezone.utc)
        with pytest.raises(ValueError):
            table.new_read_builder().with_filter(
                {"method": "greaterThan", "field": "ts", "literals": [aware]})


def test_filter_decimal_literal_prunes_and_reads():
    from decimal import Decimal

    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_temporal_table(warehouse)
        b = table.new_read_builder().with_filter(
            {"method": "equal", "field": "dec", "literals": [Decimal("12.34")]})
        splits = b.new_scan().plan().splits()
        assert len(splits) == 1
        t = pa.Table.from_batches(b.new_read().read(splits))
        assert t.column("id").to_pylist() == [1]


def test_filter_decimal_rejects_float():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_temporal_table(warehouse)
        b = table.new_read_builder()
        with pytest.raises(ValueError):
            b.with_filter({"method": "equal", "field": "dec", "literals": [12.34]})


@pytest.mark.parametrize("method,literal,expected_ids", [
    ("equal", "0.005", []),
    ("equal", "12.345", []),
    ("equal", "12.340", [1]),
    ("lessThan", "12.345", [1]),
    ("greaterThan", "56.775", [2]),
    ("lessThan", "100000000.00", [1, 2]),
    ("greaterThan", "-100000000.00", [1, 2]),
])
def test_filter_decimal_preserves_literal_precision_and_scale(
        method, literal, expected_ids):
    from decimal import Decimal

    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_temporal_table(warehouse)
        builder = table.new_read_builder().with_filter(
            {"method": method, "field": "dec", "literals": [Decimal(literal)]})
        filtered_splits = builder.new_scan().plan().splits()
        all_splits = table.new_read_builder().new_scan().plan().splits()
        # Check both file-stat pruning and row filtering without file pruning.
        for splits in (filtered_splits, all_splits):
            ids = [row["id"] for batch in builder.new_read().read(splits)
                   for row in batch.to_pylist()]
            assert sorted(ids) == expected_ids


def test_filter_unknown_field_raises():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        with pytest.raises(ValueError):
            table.new_read_builder().with_filter(
                {"method": "equal", "field": "nope", "literals": [1]})


def test_filter_type_mismatch_raises():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        b = table.new_read_builder()
        with pytest.raises(ValueError):
            b.with_filter({"method": "equal", "field": "id", "literals": [True]})
        with pytest.raises(ValueError):
            b.with_filter({"method": "equal", "field": "id", "literals": ["x"]})
        with pytest.raises(ValueError):
            b.with_filter({"method": "equal", "field": "id", "literals": [None]})


def test_filter_out_of_range_raises():
    # needs a TinyInt column
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.ndb")
        ctx.sql("CREATE TABLE paimon.ndb.nt (id INT, small TINYINT)")
        ctx.sql("INSERT INTO paimon.ndb.nt VALUES (1, 5)")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("ndb.nt")
        with pytest.raises(ValueError):
            table.new_read_builder().with_filter(
                {"method": "equal", "field": "small", "literals": [9999]})


@pytest.mark.parametrize("literals", [[], [1, 2]])
def test_filter_wrong_literal_count_raises(literals):
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        b = table.new_read_builder()
        with pytest.raises(ValueError):
            b.with_filter({"method": "equal", "field": "id", "literals": literals})


@pytest.mark.parametrize("method, literals, expected_ids", [
    ("in", [], []),
    ("notIn", [], [2, 3]),
    ("in", [None], []),
    ("notIn", [None], []),
    ("in", [None, 10], [2]),
    ("notIn", [None, 10], []),
    ("in", [10], [2]),
    ("notIn", [10], [3]),
])
def test_filter_set_predicates_follow_java_null_semantics(method, literals, expected_ids):
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.setdb")
        ctx.sql("CREATE TABLE paimon.setdb.t (id INT, value INT)")
        ctx.sql("INSERT INTO paimon.setdb.t VALUES (1, NULL), (2, 10), (3, 20)")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("setdb.t")
        builder = table.new_read_builder().with_filter({
            "method": method, "field": "value", "literals": literals,
        }).with_projection(["id"])
        batches = builder.new_read().read(builder.new_scan().plan().splits())
        actual_ids = sorted(value for batch in batches for value in batch.column(0).to_pylist())
        assert actual_ids == expected_ids


def test_filter_compound_with_unsupported_child_fails():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        pred = {"method": "and", "children": [
            {"method": "equal", "field": "id", "literals": [1]},
            {"method": "not", "children": [
                {"method": "equal", "field": "name", "literals": ["a"]},
            ]},
        ]}
        with pytest.raises(NotImplementedError):
            table.new_read_builder().with_filter(pred)


def test_filter_empty_children_raises():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        with pytest.raises(ValueError):
            table.new_read_builder().with_filter({"method": "and", "children": []})


def test_filter_overwrite():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_partitioned_table(warehouse)
        only_p2 = len(table.new_read_builder().with_filter(
            {"method": "equal", "field": "dt", "literals": ["p2"]}).new_scan().plan().splits())
        overwritten = len(table.new_read_builder()
            .with_filter({"method": "equal", "field": "dt", "literals": ["p1"]})
            .with_filter({"method": "equal", "field": "dt", "literals": ["p2"]})
            .new_scan().plan().splits())
        assert overwritten == only_p2


def test_read_returns_expected_rows():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        b = table.new_read_builder()
        splits = b.new_scan().plan().splits()
        batches = b.new_read().read(splits)
        t = pa.Table.from_batches(batches)
        assert t.num_rows == 3
        assert t.sort_by("id").to_pydict() == {"id": [1, 2, 3], "name": ["a", "b", "c"]}


def test_read_arrow_streams_expected_rows():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        builder = table.new_read_builder().with_projection(["id"])
        splits = builder.new_scan().plan().splits()
        reader = builder.new_read().read_arrow(splits)
        batches = list(reader)
        assert pa.Table.from_batches(batches).to_pydict() == {"id": [1, 2, 3]}
        assert reader.read_next_batch() is None


def test_read_arrow_close_is_idempotent_and_stops_iteration():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        builder = table.new_read_builder()
        splits = builder.new_scan().plan().splits()
        reader = builder.new_read().read_arrow(splits)

        reader.close()
        assert reader.read_next_batch() is None
        assert list(reader) == []
        reader.close()


def test_blob_descriptor_budget_counts_bit_packed_chunks(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    ctx.sql("""CREATE TABLE paimon.db.t (flag BOOLEAN, payload BLOB) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true',
        'write-only' = 'true', 'source.split.target-size' = '1b')""")
    for _ in range(3):
        ctx.sql("INSERT INTO paimon.db.t (flag, payload) VALUES (true, X'01')")
    builder = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.t").new_read_builder()
    index = RowIdReadIndex(builder.new_scan().plan().splits())
    read = builder.new_read()
    cached = read.preload_blob_descriptors(index, 4096)
    assert cached["flag"].to_pylist() == [True] * 3
    assert read.preload_blob_descriptors(index, cached.nbytes).equals(cached)
    with pytest.raises(MemoryError):
        read.preload_blob_descriptors(index, cached.nbytes - 1)


def test_preload_managed_blob_descriptors(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    ctx.sql("""CREATE TABLE paimon.db.t (id INT, payload BLOB, caption STRING) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true',
        'write-only' = 'true', 'source.split.target-size' = '1b')""")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.t")
    for ids, payloads, captions in [([1, 2], [b"a", None], ["first", "second"]),
                                    ([3, 4], [b"c", b"d"], ["third", "last"])]:
        write = table.new_batch_write_builder()
        writer = write.new_write()
        writer.write_arrow(pa.record_batch([pa.array(ids, pa.int32()), pa.array(payloads, pa.large_binary()),
                                            pa.array(captions)], names=["id", "payload", "caption"]))
        write.new_commit().commit(writer.prepare_commit())
    builder = table.new_read_builder().with_projection(["payload", "caption", "_ROW_ID"])
    splits = builder.new_scan().plan().splits()[::-1]
    assert len(splits) == 2
    all_columns = table.new_read_builder().new_read()
    blob = table.new_read_builder().with_projection(["payload"]).new_read()
    scalars = table.new_read_builder().with_projection(["caption"]).new_read()
    for split in splits:
        assert all_columns.raw_files(split) is None
        assert blob.raw_files(split) is None
        files = scalars.raw_files(split)
        assert len(files) == 1 and files[0].file_format == "parquet"
    index = RowIdReadIndex(splits)
    read = builder.new_read()
    data = read.preload_blob_descriptors(index, 4096)
    assert data.column_names == ["payload", "caption", "_ROW_ID"]
    assert data["caption"].to_pylist() == ["third", "last", "first", "second"]
    assert data["_ROW_ID"].combine_chunks().equals(index.row_ids_at(range(4)))
    locations = data["payload"].chunk(0)
    assert pa.types.is_dictionary(locations.field("file").type)
    assert len(locations.field("file").dictionary) == 2
    assert locations[3].as_py() is None
    restored = pickle.loads(pickle.dumps(data))
    refs = restored["payload"].chunk(0).take([2, 1, 3, 0, 2, 1])
    io = table.file_io()
    assert io.read_blobs(refs.slice(1), parallelism=2) == [b"d", None, b"c", b"a", b"d"]
    assert io.read_blobs(refs.slice(2, 1)) == [None]
    assert io.read_blobs(refs.slice(0, 0)) == []
    with pytest.raises(TypeError, match="BLOB locations"):
        io.read_blobs(pa.array([{"file": "a"}]))
    assert read.preload_blob_descriptors(index, data.nbytes).equals(data)
    with pytest.raises(MemoryError, match="descriptor_cache_max_bytes"):
        read.preload_blob_descriptors(index, data.nbytes - 1)
    only = table.new_read_builder().with_projection(["payload"]).new_read()
    assert only.preload_blob_descriptors(index, 4096).column_names == ["payload"]
    empty = RowIdReadIndex([])
    assert only.preload_blob_descriptors(empty, 4096).num_rows == 0
    assert read.preload_blob_descriptors(empty, 4096).schema == data.schema
    selected = table.new_read_builder().with_row_ranges([(0, 0), (2, 2)]).new_scan().plan()
    for items in (selected, selected.splits()):
        with pytest.raises(ValueError, match="managed BLOB"):
            read.preload_blob_descriptors(RowIdReadIndex(items), 4096)
    for invalid in (table.new_read_builder().with_limit(1),
                    table.new_read_builder().with_projection(["id"]),
                    table.copy({"blob-as-descriptor": "true"}).new_read_builder()):
        with pytest.raises(ValueError, match="managed BLOB"):
            invalid.new_read().preload_blob_descriptors(index, 4096)
    with pytest.raises(ValueError, match="managed BLOB"):
        read.preload_blob_descriptors(RowIdReadIndex(splits * 2), 4096)


@pytest.mark.parametrize("method", ["read", "read_arrow"])
@pytest.mark.parametrize("descriptors", [False, True])
@pytest.mark.parametrize("ordered", [False, True])
@pytest.mark.parametrize("with_caption", [False, True])
def test_filtered_blob_read_automatic_parallelism(tmp_path, method, descriptors, ordered, with_caption):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    ctx.sql("""CREATE TABLE paimon.db.t (id INT, payload BLOB, caption STRING) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true',
        'data-evolution.write-cols-optimization.enabled' = 'true',
        'write-only' = 'true', 'source.split.target-size' = '1b')""")
    for i in range(1, 4):
        ctx.sql(f"INSERT INTO paimon.db.t (id, payload, caption) VALUES ({i}, X'0{i}', 'text-{i}')")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.t")
    table = table.copy({"blob-as-descriptor": str(descriptors).lower()})
    builder = table.new_read_builder().with_filter(
        {"method": "greaterThan", "field": "id", "literals": [0]}
    )
    if not with_caption:
        builder.with_projection(["id", "payload"])
    splits = list(reversed(builder.new_scan().plan().splits()))
    assert len(splits) == 3
    assert all(any(f.path.endswith(".blob") and f.file_size > 0 for f in split.files())
               for split in splits)
    read = builder.new_read()
    expected = [row for batch in read.read(splits, parallelism=1, ordered=True) for row in batch.to_pylist()]
    actual = [row for batch in getattr(read, method)(splits, parallelism=None, ordered=ordered)
              for row in batch.to_pylist()]
    if ordered:
        assert actual == expected
    else:
        assert sorted(actual, key=lambda row: row["id"]) == sorted(expected, key=lambda row: row["id"])
    assert sorted(row["id"] for row in actual) == [1, 2, 3]
    for row in actual:
        if with_caption:
            assert row["caption"] == f"text-{row['id']}"
        if descriptors:
            assert len(row["payload"]) > 1
        else:
            assert row["payload"] == bytes([row["id"]])


@pytest.mark.parametrize("method", ["read", "read_arrow"])
def test_filtered_read_accepts_automatic_parallelism(method):
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_partitioned_table(warehouse)
        builder = table.new_read_builder().with_projection(["id", "dt"]).with_filter(
            {"method": "greaterThan", "field": "id", "literals": [0]}
        )
        splits = list(reversed(builder.new_scan().plan().splits()))
        assert len(splits) >= 3
        read = builder.new_read()
        expected = [row for batch in read.read(splits, parallelism=1, ordered=True)
                    for row in batch.to_pylist()]
        actual = [row for batch in getattr(read, method)(splits, parallelism=None, ordered=True)
                  for row in batch.to_pylist()]
        assert actual == expected


@pytest.mark.parametrize("method", ["read", "read_arrow"])
@pytest.mark.parametrize("ordered", [False, True])
def test_parallel_read_preserves_rows_and_requested_split_order(method, ordered):
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_partitioned_table(warehouse)
        builder = table.new_read_builder().with_projection(["id", "dt"])
        splits = list(reversed(builder.new_scan().plan().splits()))
        assert len(splits) >= 3
        read = builder.new_read()
        expected = [row for split in splits for batch in read.read([split])
                    for row in batch.to_pylist()]
        # Generators follow the same iterable contract as the original reader.
        batches = getattr(read, method)((split for split in splits), parallelism=3, ordered=ordered)
        actual = [row for batch in batches for row in batch.to_pylist()]
        assert sorted(actual, key=lambda row: row["id"]) == sorted(expected, key=lambda row: row["id"])
        if ordered:
            assert actual == expected


@pytest.mark.parametrize("method", ["read", "read_arrow"])
@pytest.mark.parametrize("ordered", [False, True])
@pytest.mark.parametrize("limit", [0, 1, 3])
def test_parallel_read_shares_filter_and_limit_across_splits(method, ordered, limit):
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_partitioned_table(warehouse)
        splits = table.new_read_builder().new_scan().plan().splits()
        builder = (table.new_read_builder().with_projection(["id"])
                   .with_filter({"method": "greaterThan", "field": "id", "literals": [1]}))
        read = builder.new_read()
        expected = [row for split in splits for batch in read.read([split])
                    for row in batch.to_pylist()]
        limited = builder.with_limit(limit).new_read()
        batches = getattr(limited, method)(splits, parallelism=3, ordered=ordered)
        actual = [row for batch in batches for row in batch.to_pylist()]
        assert len(actual) == min(limit, len(expected))
        assert all(row in expected for row in actual)
        assert len({row["id"] for row in actual}) == len(actual)
        if ordered:
            assert actual == expected[:limit]


@pytest.mark.parametrize("method", ["read", "read_arrow"])
def test_parallel_read_keeps_zero_column_row_counts(method):
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_partitioned_table(warehouse)
        splits = table.new_read_builder().new_scan().plan().splits()
        read = table.new_read_builder().with_projection([]).with_limit(3).new_read()
        batches = list(getattr(read, method)(splits, parallelism=3, ordered=True))
        assert sum(batch.num_rows for batch in batches) == 3
        assert all(batch.num_columns == 0 for batch in batches)


@pytest.mark.parametrize("method", ["read", "read_arrow"])
def test_parallel_read_rejects_zero_parallelism_before_empty_splits(method):
    with tempfile.TemporaryDirectory() as warehouse:
        read = _make_table_with_data(warehouse).new_read_builder().new_read()
        with pytest.raises(ValueError, match="parallelism"):
            getattr(read, method)([], parallelism=0)


def test_parallel_read_arrow_close_after_first_batch_stops_iteration():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_partitioned_table(warehouse)
        builder = table.new_read_builder()
        splits = builder.new_scan().plan().splits()
        reader = builder.new_read().read_arrow(splits, parallelism=3)
        assert next(reader).num_rows > 0
        reader.close()
        assert reader.read_next_batch() is None
        assert list(reader) == []
        reader.close()


def test_read_empty_splits():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        assert table.new_read_builder().new_read().read([]) == []
        assert list(table.new_read_builder().new_read().read_arrow([])) == []


def test_read_empty_splits_still_validates_projection():
    # An invalid projection must fail regardless of split count; the empty-splits
    # fast path should not bypass config validation.
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        read = table.new_read_builder().with_projection(["does_not_exist"]).new_read()
        with pytest.raises(Exception):
            read.read([])
        with pytest.raises(Exception):
            read.read_arrow([])


def test_read_non_split_raises_typeerror():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        with pytest.raises(TypeError):
            table.new_read_builder().new_read().read([object()])


def test_read_pickled_split():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        b = table.new_read_builder()
        splits = b.new_scan().plan().splits()
        pickled = [pickle.loads(pickle.dumps(s)) for s in splits]
        batches = b.new_read().read(pickled)
        t = pa.Table.from_batches(batches)
        assert t.num_rows == 3
        assert sorted(t.column("id").to_pylist()) == [1, 2, 3]


def test_read_projection_applied():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        b = table.new_read_builder().with_projection(["id"])
        splits = b.new_scan().plan().splits()
        batches = b.new_read().read(splits)
        t = pa.Table.from_batches(batches)
        assert t.schema.names == ["id"]
        assert sorted(t.column("id").to_pylist()) == [1, 2, 3]


def test_read_is_config_snapshot():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        b = table.new_read_builder().with_projection(["id"])
        splits = b.new_scan().plan().splits()
        read = b.new_read()
        b.with_projection(["name"])  # mutate builder AFTER new_read()
        t = pa.Table.from_batches(read.read(splits))
        assert t.schema.names == ["id"]


def test_read_with_filter_smoke():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        b = table.new_read_builder().with_filter(
            {"method": "greaterOrEqual", "field": "id", "literals": [1]})
        splits = b.new_scan().plan().splits()
        batches = b.new_read().read(splits)
        assert isinstance(batches, list)


def _make_two_snapshot_table(warehouse):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": warehouse})
    ctx.sql("CREATE SCHEMA paimon.tdb")
    ctx.sql("CREATE TABLE paimon.tdb.t (id INT, name STRING)")
    ctx.sql("INSERT INTO paimon.tdb.t VALUES (1, 'a')")            # snapshot 1
    ctx.sql("INSERT INTO paimon.tdb.t VALUES (2, 'b'), (3, 'c')")  # snapshot 2
    return ctx


def _rows(batches):
    return sum(b.num_rows for b in batches)


def test_time_travel_by_snapshot_id():
    with tempfile.TemporaryDirectory() as warehouse:
        _make_two_snapshot_table(warehouse)
        table = PaimonCatalog({"warehouse": warehouse}).get_table("tdb.t")
        builder = table.new_read_builder({"scan.snapshot-id": "1"})
        splits = builder.new_scan().plan().splits()
        batches = builder.new_read().read(splits)
        assert _rows(batches) == 1  # only snapshot 1's row


def test_time_travel_by_timestamp_string():
    from pathlib import Path

    with tempfile.TemporaryDirectory() as warehouse:
        _make_two_snapshot_table(warehouse)
        snapshot_path = Path(warehouse) / "tdb.db/t/snapshot/snapshot-1"
        snapshot = json.loads(snapshot_path.read_text())
        snapshot["timeMillis"] = 86_400_000  # 1970-01-02 UTC
        snapshot_path.write_text(json.dumps(snapshot))
        table = PaimonCatalog({"warehouse": warehouse}).get_table("tdb.t")
        for mode in [{}, {"scan.mode": "from-timestamp"}]:
            builder = table.new_read_builder(
                {"scan.timestamp": "1970-01-03 00:00:00.123456789", **mode})
            splits = builder.new_scan().plan().splits()
            result = pa.Table.from_batches(builder.new_read().read(splits))
            assert result.column("id").to_pylist() == [1]
        for value in ["invalid", "1970-01-01 00:00:00"]:
            with pytest.raises(ValueError, match="did not resolve"):
                table.new_read_builder({"scan.timestamp": value}).new_scan()
        with pytest.raises(ValueError, match="Only one"):
            table.new_read_builder({"scan.timestamp": "1970-01-03",
                                    "scan.timestamp-millis": "172800000"})


def test_time_travel_by_tag_name():
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = _make_two_snapshot_table(warehouse)
        ctx.sql("CALL sys.create_tag(table => 'tdb.t', tag => 'v1', snapshot_id => 1)")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("tdb.t")
        builder = table.new_read_builder({"scan.tag-name": "v1"})
        splits = builder.new_scan().plan().splits()
        assert _rows(builder.new_read().read(splits)) == 1


def test_scan_version_adapts_before_binding_selector_validation():
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = _make_two_snapshot_table(warehouse)
        ctx.sql("CALL sys.create_tag(table => 'tdb.t', tag => 'v1', snapshot_id => 1)")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("tdb.t")
        for version, key in [("1", "scan.snapshot-id"), ("v1", "scan.tag-name")]:
            builder = table.new_read_builder({"scan.version": version, key: "invalid"})
            plan = builder.new_scan().plan()
            assert plan.snapshot_id() == 1
            assert pa.Table.from_batches(builder.new_read().read(plan.splits())).to_pydict() == {
                "id": [1], "name": ["a"]}
        for opts in [
                {"scan.version": "1", "scan.tag-name": "v1"},
                {"scan.version": "v1", "scan.snapshot-id": "1"}]:
            with pytest.raises(ValueError, match="did not resolve"):
                table.new_read_builder(opts).new_scan()


def test_time_travel_unresolved_snapshot_raises():
    with tempfile.TemporaryDirectory() as warehouse:
        _make_two_snapshot_table(warehouse)
        table = PaimonCatalog({"warehouse": warehouse}).get_table("tdb.t")
        with pytest.raises(ValueError, match="did not resolve"):
            table.new_read_builder({"scan.snapshot-id": "999"}).new_scan()


def test_time_travel_unresolved_watermark_raises():
    with tempfile.TemporaryDirectory() as warehouse:
        _make_two_snapshot_table(warehouse)
        table = PaimonCatalog({"warehouse": warehouse}).get_table("tdb.t")
        # The Rust commit path never writes watermarks, so no snapshot matches;
        # the binding must raise instead of silently reading latest.
        with pytest.raises(ValueError, match="did not resolve"):
            table.new_read_builder({"scan.watermark": "1"}).new_scan()


@pytest.mark.parametrize("mode", [None, "incremental"])
def test_incremental_between_reads_only_changes_after_start(mode):
    with tempfile.TemporaryDirectory() as warehouse:
        _make_two_snapshot_table(warehouse)
        table = PaimonCatalog({"warehouse": warehouse}).get_table("tdb.t")
        options = {"incremental-between": "1,2"}
        if mode is not None:
            options["scan.mode"] = mode
        builder = table.new_read_builder(options)
        splits = builder.new_scan().plan().splits()
        batches = builder.new_read().read(splits)
        assert pa.Table.from_batches(batches).column("id").to_pylist() == [2, 3]


def test_explicit_scan_mode_with_matching_selector_reads_snapshot():
    # Java's CoreOptions.setDefaultValues() writes scan.mode=from-snapshot next
    # to scan.snapshot-id, so configs from the Java toolchain carry both keys.
    with tempfile.TemporaryDirectory() as warehouse:
        _make_two_snapshot_table(warehouse)
        table = PaimonCatalog({"warehouse": warehouse}).get_table("tdb.t")
        builder = table.new_read_builder(
            {"scan.mode": "from-snapshot", "scan.snapshot-id": "1"})
        splits = builder.new_scan().plan().splits()
        assert _rows(builder.new_read().read(splits)) == 1


def test_explicit_scan_mode_without_selector_raises():
    with tempfile.TemporaryDirectory() as warehouse:
        _make_two_snapshot_table(warehouse)
        table = PaimonCatalog({"warehouse": warehouse}).get_table("tdb.t")
        with pytest.raises(ValueError, match="from-snapshot"):
            table.new_read_builder({"scan.mode": "from-snapshot"})


def test_incremental_scan_mode_requires_window():
    with tempfile.TemporaryDirectory() as warehouse:
        _make_two_snapshot_table(warehouse)
        table = PaimonCatalog({"warehouse": warehouse}).get_table("tdb.t")
        with pytest.raises(ValueError, match="incremental-between-timestamp"):
            table.new_read_builder({"scan.mode": "incremental"})


def test_scan_option_non_string_value_raises_type_error():
    with tempfile.TemporaryDirectory() as warehouse:
        _make_two_snapshot_table(warehouse)
        table = PaimonCatalog({"warehouse": warehouse}).get_table("tdb.t")
        with pytest.raises(TypeError):
            table.new_read_builder({"scan.snapshot-id": 1})


def test_new_read_builder_none_options_reads_latest():
    with tempfile.TemporaryDirectory() as warehouse:
        _make_two_snapshot_table(warehouse)
        table = PaimonCatalog({"warehouse": warehouse}).get_table("tdb.t")
        builder = table.new_read_builder()  # no options → latest
        splits = builder.new_scan().plan().splits()
        assert _rows(builder.new_read().read(splits)) == 3


def test_time_travel_filter_uses_travelled_schema():
    # Snapshot 1 predates the 'age' column. Travelling to it and filtering on
    # 'age' must fail (not in the travelled schema), while filtering on a
    # column present in that schema ('name') must succeed. This proves
    # with_filter validates against the travelled schema, not the latest one.
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.edb")
        ctx.sql("CREATE TABLE paimon.edb.t (id INT, name STRING)")
        ctx.sql("INSERT INTO paimon.edb.t VALUES (1, 'a')")           # snapshot 1, schema 0
        ctx.sql("ALTER TABLE paimon.edb.t ADD COLUMN age INT")
        ctx.sql("INSERT INTO paimon.edb.t VALUES (2, 'b', 20)")       # snapshot 2, schema 1
        catalog = PaimonCatalog({"warehouse": warehouse})

        # Filtering on the post-travel-absent column must fail.
        travelled = catalog.get_table("edb.t").new_read_builder({"scan.snapshot-id": "1"})
        with pytest.raises(ValueError):
            travelled.with_filter({"method": "equal", "field": "age", "literals": [20]})

        # Filtering on a column present in the travelled schema must succeed.
        travelled_ok = catalog.get_table("edb.t").new_read_builder({"scan.snapshot-id": "1"})
        plan = travelled_ok.with_filter(
            {"method": "equal", "field": "name", "literals": ["a"]}
        ).new_scan().plan()
        assert plan is not None


def test_time_travel_conflicting_selectors_raises():
    with tempfile.TemporaryDirectory() as warehouse:
        _make_two_snapshot_table(warehouse)
        table = PaimonCatalog({"warehouse": warehouse}).get_table("tdb.t")
        with pytest.raises(ValueError, match="Only one time-travel selector") as exc:
            table.new_read_builder({"scan.snapshot-id": "1", "scan.tag-name": "t"})
        # both offending keys are named
        assert "scan.snapshot-id" in str(exc.value)
        assert "scan.tag-name" in str(exc.value)


def test_time_travel_watermark_conflicting_selector_raises():
    with tempfile.TemporaryDirectory() as warehouse:
        _make_two_snapshot_table(warehouse)
        table = PaimonCatalog({"warehouse": warehouse}).get_table("tdb.t")
        with pytest.raises(ValueError, match="Only one time-travel selector") as exc:
            table.new_read_builder({"scan.watermark": "1", "scan.snapshot-id": "1"})
        assert "scan.watermark" in str(exc.value)
        assert "scan.snapshot-id" in str(exc.value)


def test_split_serialize_produces_split_v1_binary():
    import struct

    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_table_with_data(warehouse)
        splits = table.new_read_builder().new_scan().plan().splits()
        assert splits
        data = splits[0].serialize()
        assert isinstance(data, (bytes, bytearray))
        # SplitSerializer frame: "SPLIT_V1" + version(1) + type-id(1=DATA_SPLIT)
        assert data[:8] == b"SPLIT_V1"
        version, type_id = struct.unpack_from(">ii", data, 8)
        assert version == 1
        assert type_id == 1
        # DataSplit body follows: MAGIC + VERSION
        magic, body_version = struct.unpack_from(">qi", data, 16)
        assert magic == -2394839472490812314
        assert body_version == 9
        assert splits[0].serialize() == data  # deterministic


def test_split_serialize_carries_partition_and_reads():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_partitioned_table(warehouse)
        b = table.new_read_builder().with_filter(
            {"method": "equal", "field": "dt", "literals": ["p1"]})
        splits = b.new_scan().plan().splits()
        assert splits
        assert b"p1" in splits[0].serialize()  # partition value encoded
        # partition filter pruned to p1
        t = pa.Table.from_batches(b.new_read().read(splits))
        assert sorted(t.column("id").to_pylist()) == [1, 2]


def test_split_serialize_encodes_deletions_and_external_path():
    # plan() can't produce these; inject them via the serde payload.
    import json

    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_string_table(warehouse)  # two files
        split = table.new_read_builder().new_scan().plan().splits()[0]
        cls, (raw,) = split.__reduce__()
        payload = json.loads(bytes(raw))
        n = len(payload["data_files"])
        assert n >= 2
        payload["data_deletion_files"] = [
            {"path": "dv/idx-0", "offset": 4, "length": 20, "cardinality": 3}
        ] + [None] * (n - 1)
        payload["data_files"][0]["_EXTERNAL_PATH"] = "s3://ext/data-0.parquet"

        split = cls(json.dumps(payload).encode())
        assert split.files()[0].path == "s3://ext/data-0.parquet"
        assert split.total_size() == sum(file.file_size for file in split.files())
        data = split.serialize()
        assert b"dv/idx-0" in data                 # deletion file path
        assert b"s3://ext/data-0.parquet" in data  # external path


def test_combined_incremental_plan_preserves_pk_events_and_range():
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.incdb")
        # Keep the explicit incremental window aligned with these two writes.
        ctx.sql("""CREATE TABLE paimon.incdb.t (id INT, value INT, PRIMARY KEY (id))
            WITH ('bucket' = '1', 'changelog-producer' = 'none', 'write-only' = 'true')""")
        ctx.sql("INSERT INTO paimon.incdb.t VALUES (1, 10)")
        ctx.sql("INSERT INTO paimon.incdb.t VALUES (1, 20)")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("incdb.t")
        builder = table.new_read_builder()
        scan = builder.new_incremental_scan(0, 2)
        plan = scan.plan()
        assert plan.snapshot_id() == 2
        assert len(plan.splits()) == 1
        assert pa.Table.from_batches(builder.new_read().read(plan.splits())).to_pydict() == {
            "id": [1, 1], "value": [10, 20]}
        assert [s.serialize() for s in scan.plan().splits()] == [
            s.serialize() for s in plan.splits()]
        assert all(s.is_streaming() for s in plan.splits())
        assert plan.splits()[0].serialize()[-2] == 1  # Java isStreaming flag
        import pickle
        restored = pickle.loads(pickle.dumps(plan.splits()[0]))
        assert restored.is_streaming()
        assert restored.serialize() == (
            plan.splits()[0].serialize())
        selected = builder.new_incremental_scan(1, 2).plan()
        assert selected.snapshot_id() == 2
        assert pa.Table.from_batches(builder.new_read().read(selected.splits())).to_pydict() == {
            "id": [1], "value": [20]}
        empty = builder.new_incremental_scan(2, 2).plan()
        assert empty.splits() == []
        assert empty.snapshot_id() == 2
        for start, end in ((-1, 2), (0, 3), (2, 1)):
            with pytest.raises(ValueError, match="out of available range"):
                builder.new_incremental_scan(start, end).plan()


def test_combined_incremental_retains_predicate_and_projection():
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = _make_two_snapshot_table(warehouse)
        ctx.sql("INSERT INTO paimon.tdb.t VALUES (4, 'd')")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("tdb.t")
        builder = table.new_read_builder().with_projection(["id"]).with_filter(
            {"method": "greaterThan", "field": "id", "literals": [2]})
        plan = builder.new_incremental_scan(0, 2).plan()
        result = pa.Table.from_batches(builder.new_read().read(plan.splits()))
        assert result.to_pydict() == {"id": [3]}


def _native_split_file_names(splits):
    names = []
    for split in splits:
        _, (state,) = split.__reduce__()
        payload = json.loads(bytes(state))
        names.extend(file_["_FILE_NAME"] for file_ in payload["data_files"])
    return names


def _make_input_changelog_table(warehouse):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": warehouse})
    ctx.sql("CREATE SCHEMA paimon.cldb")
    # The range/packing tests below inspect two raw input-changelog commits.
    ctx.sql("""CREATE TABLE paimon.cldb.t (id INT, value STRING, PRIMARY KEY (id))
        WITH ('bucket' = '1', 'changelog-producer' = 'input', 'write-only' = 'true')""")
    ctx.sql("INSERT INTO paimon.cldb.t VALUES (1, 'a'), (2, 'b')")
    ctx.sql("INSERT INTO paimon.cldb.t VALUES (3, 'c')")
    return PaimonCatalog({"warehouse": warehouse}).get_table("cldb.t")


def test_incremental_changelog_and_auto_plan_physical_changelog_files():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_input_changelog_table(warehouse)
        builder = table.new_read_builder().with_include_row_kind(True)

        delta = builder.new_incremental_scan(0, 2).plan()
        assert all(name.startswith("data-")
                   for name in _native_split_file_names(delta.splits()))

        for mode in ("changelog", "CHANGELOG", "auto"):
            plan = builder.new_incremental_scan(0, 2, mode).plan()
            assert plan.snapshot_id() == 2
            assert plan.splits()
            assert all(split.is_streaming() for split in plan.splits())
            assert all(name.startswith("changelog-")
                       for name in _native_split_file_names(plan.splits()))
            actual = pa.Table.from_batches(
                builder.new_read().read(plan.splits())).to_pydict()
            assert actual == {
                "rowkind": ["+I", "+I", "+I"],
                "id": [1, 2, 3],
                "value": ["a", "b", "c"],
            }

        second = builder.new_incremental_scan(1, 2, "changelog").plan()
        assert pa.Table.from_batches(
            builder.new_read().read(second.splits())).to_pydict() == {
                "rowkind": ["+I"], "id": [3], "value": ["c"]}
        empty = builder.new_incremental_scan(2, 2, "changelog").plan()
        assert empty.snapshot_id() == 2
        assert empty.splits() == []


@pytest.mark.parametrize("method", ["read", "read_arrow"])
@pytest.mark.parametrize("ordered", [False, True])
def test_parallel_read_keeps_streaming_row_kinds(method, ordered):
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.parallel_changes")
        ctx.sql("""CREATE TABLE paimon.parallel_changes.t (
            dt STRING, id INT, value STRING, PRIMARY KEY (dt, id)
        ) PARTITIONED BY (dt) WITH (
            'bucket' = '1', 'changelog-producer' = 'input', 'write-only' = 'true')""")
        ctx.sql("INSERT INTO paimon.parallel_changes.t VALUES ('p1', 1, 'a'), ('p2', 2, 'b')")
        ctx.sql("INSERT INTO paimon.parallel_changes.t VALUES ('p3', 3, 'c')")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("parallel_changes.t")
        builder = table.new_read_builder().with_projection(["id"]).with_include_row_kind(True)
        splits = list(reversed(builder.new_incremental_scan(0, 2, "changelog").plan().splits()))
        assert len(splits) == 3
        assert all(split.is_streaming() for split in splits)
        read = builder.new_read()
        expected = [row for split in splits for batch in read.read([split])
                    for row in batch.to_pylist()]
        batches = getattr(read, method)(splits, parallelism=3, ordered=ordered)
        actual = [row for batch in batches for row in batch.to_pylist()]
        assert sorted(actual, key=lambda row: row["id"]) == [
            {"rowkind": "+I", "id": 1}, {"rowkind": "+I", "id": 2}, {"rowkind": "+I", "id": 3}]
        if ordered:
            assert actual == expected


@pytest.mark.parametrize("mode", ["changelog", "auto"])
def test_batch_incremental_changelog_packing_sharding_and_limits(mode):
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_input_changelog_table(warehouse)
        builder = table.new_read_builder().with_include_row_kind(True)
        full = builder.new_incremental_scan(0, 2, mode).plan()
        # Java packs changelogs over the whole range, rather than once per
        # snapshot. The two commits in this bucket fit into one split.
        assert len(full.splits()) == 1
        assert len(_native_split_file_names(full.splits())) == 2
        names, rows = [], []
        for index in range(3):
            scan = builder.new_incremental_scan(0, 2, mode).with_shard(index, 3)
            plan = scan.plan()
            assert plan.snapshot_id() == 2
            assert all(split.is_streaming() for split in plan.splits())
            names.extend(_native_split_file_names(plan.splits()))
            batches = builder.new_read().read(plan.splits())
            if batches:
                rows.extend(pa.Table.from_batches(batches).to_pylist())
            for boundary in (0, 2):
                empty = builder.new_incremental_scan(boundary, boundary, mode).with_shard(index, 3).plan()
                assert empty.snapshot_id() == boundary
                assert empty.splits() == []
        assert sorted(names) == sorted(_native_split_file_names(full.splits()))
        assert sorted((row['rowkind'], row['id'], row['value']) for row in rows) == [
            ('+I', 1, 'a'), ('+I', 2, 'b'), ('+I', 3, 'c')]
        limited = (table.new_read_builder().with_limit(1).with_include_row_kind(True))
        plan = limited.new_incremental_scan(0, 2, mode).with_shard(0, 3).plan()
        result = pa.Table.from_batches(limited.new_read().read(plan.splits())).to_pylist()
        assert len(result) == 1
        assert result[0] in rows


def test_incremental_changelog_keeps_filter_projection_and_validates_mode():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_input_changelog_table(warehouse)
        builder = (table.new_read_builder()
                   .with_projection(["id"])
                   .with_filter({
                       "method": "greaterThan",
                       "field": "id",
                       "literals": [1],
                   })
                   .with_include_row_kind(True))
        plan = builder.new_incremental_scan(0, 2, "changelog").plan()
        assert pa.Table.from_batches(
            builder.new_read().read(plan.splits())).to_pydict() == {
                "rowkind": ["+I", "+I"], "id": [2, 3]}

        for mode, message in (("diff", "before/after"), ("unknown", "expected")):
            with pytest.raises(ValueError, match=message):
                table.new_read_builder().new_incremental_scan(0, 2, mode)


def test_de_snapshot_diff(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.changes")
    ctx.sql("""CREATE TABLE paimon.changes.t (id INT, name STRING) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true',
        'deletion-vectors.enabled' = 'true')""")
    ctx.sql("INSERT INTO paimon.changes.t (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, NULL)")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("changes.t")

    def update(ids, names):
        builder = table.new_batch_write_builder()
        writer = builder.new_update().with_update_type(["id"]).new_update_by_row_id()
        messages = writer.update_columns(pa.table({"_ROW_ID": ids, "name": names}), ["name"])
        builder.new_commit().commit(messages)

    update([0, 1, 3], ["A", "B", "D"])
    update([0, 2], ["a", "C"])
    builder = table.new_batch_write_builder()
    builder.new_commit().commit(builder.new_update().delete_by_row_id([2]))
    ctx.sql("INSERT INTO paimon.changes.t (id, name) VALUES (5, 'e')")

    def ids(builder, scan):
        plan = scan.plan()
        assert plan.snapshot_id() == 5
        splits = [Split.deserialize(split.serialize()) for split in plan.splits()]
        return sorted(value for batch in builder.new_read().read(splits)
                      for value in batch.column("id").to_pylist())

    # The changed column is absent from the output. Rows 1 and 3 were
    # subsequently restored and deleted, respectively.
    reader = table.new_read_builder().with_projection(["id"])
    assert ids(reader, reader.new_incremental_scan(1, 5, "diff")) == [2, 4, 5]
    assert ids(reader, reader.new_incremental_scan(4, 5, "diff")) == [5]
    assert reader.new_incremental_scan(3, 4, "diff").plan().splits() == []
    assert reader.new_incremental_scan(5, 5, "diff").plan().splits() == []
    with pytest.raises(ValueError, match="out of available range"):
        reader.new_incremental_scan(0, 5, "diff").plan()
    configured = table.new_read_builder({
        "incremental-between": "1,5", "incremental-between-scan-mode": "DIFF",
    }).with_projection(["id"])
    configured.with_filter({"method": "greaterThan", "field": "id", "literals": [2]})
    assert ids(configured, configured.new_scan()) == [4, 5]
    for mode in ("diff", "delta", "changelog", "auto"):
        with pytest.raises(ValueError, match="all_files=True.*new_incremental_scan"):
            reader.new_incremental_scan(1, 4, mode).plan(all_files=True)
    for scan in (reader.new_incremental_scan(1, 5, "diff"),
                 reader.new_incremental_scan(5, 5, "diff"), configured.new_scan()):
        with pytest.raises(NotImplementedError, match="supplied index results"):
            scan.with_global_index_result(GlobalIndexResult.from_row_ranges([(0, 0)])).plan()
    selected = table.new_read_builder().with_projection(["id"])
    selected.with_filter({"method": "equal", "field": "_ROW_ID", "literals": [1]})
    assert ids(selected, selected.new_incremental_scan(1, 5, "diff")) == [2]


def _make_de_position_table(warehouse):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": warehouse})
    ctx.sql("CREATE SCHEMA paimon.posdb")
    ctx.sql("""CREATE TABLE paimon.posdb.t (id INT, value STRING) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    ctx.sql("INSERT INTO paimon.posdb.t (id, value) VALUES (0, 'a'), (1, 'b'), (2, 'c')")
    ctx.sql("INSERT INTO paimon.posdb.t (id, value) VALUES (3, 'd'), (4, 'e'), (5, 'f')")
    return PaimonCatalog({"warehouse": warehouse}).get_table("posdb.t")


def test_row_position_slice_roundtrip_and_shards_read_exact_rows():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_de_position_table(warehouse)
        builder = table.new_read_builder().with_projection(["id"])
        scan = builder.new_scan()
        assert scan.with_row_position_slice(2, 5) is scan
        plan = scan.plan()
        restored = [pickle.loads(pickle.dumps(s)) for s in plan.splits()]
        assert pa.Table.from_batches(builder.new_read().read(restored)).column("id").to_pylist() == [2, 3, 4]
        assert plan.snapshot_id() == 2
        for index, expected in enumerate(([0, 1], [2, 3], [4], [5])):
            shard = builder.new_scan().with_shard(index, 4, balanced=True).plan()
            actual = pa.Table.from_batches(builder.new_read().read(shard.splits()))
            assert actual.column("id").to_pylist() == expected
        assert builder.new_scan().with_row_position_slice(8, 9).plan().splits() == []
        assert builder.new_scan().with_shard(8, 9, balanced=True).plan().splits() == []
        # Explicit row IDs intersect the position selection; they do not renumber it.
        builder.with_row_ranges([(1, 3)])
        intersection = builder.new_scan().with_row_position_slice(2, 5).plan()
        assert pa.Table.from_batches(builder.new_read().read(intersection.splits())).column("id").to_pylist() == [2, 3]


def test_row_position_selection_validates_parameters_and_combinations():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_de_position_table(warehouse)
        builder = table.new_read_builder()
        for start, end in ((1, 1), (3, 2)):
            with pytest.raises(ValueError, match="slice"):
                builder.new_scan().with_row_position_slice(start, end)
        for index, count in ((0, 0), (2, 2)):
            with pytest.raises(ValueError, match="shard"):
                builder.new_scan().with_shard(index, count, balanced=True)
        with pytest.raises(ValueError, match="cannot be used simultaneously"):
            builder.new_scan().with_row_position_slice(0, 1).with_shard(0, 2, balanced=True)
        with pytest.raises(ValueError, match="cannot be used simultaneously"):
            builder.new_scan().with_shard(0, 2, balanced=True).with_row_position_slice(0, 1)


def _make_append_position_table(warehouse, row_tracking=False):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": warehouse})
    ctx.sql("CREATE SCHEMA paimon.appendpos")
    options = " WITH ('source.split.target-size' = '1b'"
    if row_tracking:
        options += ", 'row-tracking.enabled' = 'true'"
    options += ")"
    ctx.sql("CREATE TABLE paimon.appendpos.t (id INT, value STRING)" + options)
    for start in range(0, 9, 3):
        values = ", ".join(
            "(%d, '%s')" % (value, chr(ord('a') + value))
            for value in range(start, start + 3)
        )
        ctx.sql("INSERT INTO paimon.appendpos.t VALUES " + values)
    return PaimonCatalog({"warehouse": warehouse}).get_table("appendpos.t")


@pytest.mark.parametrize("row_tracking", [False, True])
def test_append_row_position_slices_and_shards_are_native_readable(row_tracking):
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_append_position_table(warehouse, row_tracking)
        builder = table.new_read_builder().with_projection(["id"])
        if not row_tracking:
            assert not RowIdReadIndex(builder.new_scan().plan()).supports_lookup()
            sliced = builder.new_scan().with_row_position_slice(2, 7).plan()
            assert not RowIdReadIndex(sliced).supports_lookup()

        for start, end, expected in (
            (0, 1, [0]),
            (2, 7, [2, 3, 4, 5, 6]),
            (7, 100, [7, 8]),
            (20, 22, []),
        ):
            plan = builder.new_scan().with_row_position_slice(start, end).plan()
            restored = [Split.deserialize(split.serialize()) for split in plan.splits()]
            batches = builder.new_read().read(restored, ordered=True)
            actual = pa.Table.from_batches(batches).column("id").to_pylist() if batches else []
            assert actual == expected
            assert plan.snapshot_id() == 3

        shards = []
        for index, expected in enumerate(([0, 1, 2], [3, 4], [5, 6], [7, 8])):
            plan = builder.new_scan().with_shard(index, 4, balanced=True).plan()
            actual = pa.Table.from_batches(builder.new_read().read(plan.splits(), ordered=True))
            values = actual.column("id").to_pylist()
            assert values == expected
            shards.extend(values)
        assert shards == list(range(9))


@pytest.mark.parametrize("row_tracking", [False, True])
@pytest.mark.parametrize("limit,expected", [(None, [4, 5, 6, 7]), (2, [4, 5])])
def test_append_row_positions_follow_stats_pruned_file_order_before_limit(row_tracking, limit, expected):
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_append_position_table(warehouse, row_tracking)
        builder = (
            table.new_read_builder()
            .with_projection(["id"])
            .with_filter({"method": "greaterOrEqual", "field": "id", "literals": [3]})
        )
        if limit is not None:
            builder.with_limit(limit)
        plan = builder.new_scan().with_row_position_slice(1, 5).plan()
        # Stats remove the first file before positions are assigned. LIMIT
        # must not truncate the candidate files before applying the slice.
        full_selection = (
            table.new_read_builder()
            .with_projection(["id"])
            .new_read()
            .read(plan.splits(), ordered=True)
        )
        assert pa.Table.from_batches(full_selection).column("id").to_pylist() == [4, 5, 6, 7]
        actual = pa.Table.from_batches(builder.new_read().read(plan.splits(), ordered=True))
        # The configured reader enforces the final LIMIT after selection.
        assert actual.column("id").to_pylist() == expected


def test_append_incremental_row_positions_use_combined_delta_order():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_append_position_table(warehouse)
        builder = table.new_read_builder().with_projection(["id"])
        for start_snapshot, end_snapshot, start, end, expected in (
            (0, 3, 2, 7, [2, 3, 4, 5, 6]),
            (1, 3, 1, 4, [4, 5, 6]),
        ):
            plan = (
                builder.new_incremental_scan(start_snapshot, end_snapshot)
                .with_row_position_slice(start, end)
                .plan()
            )
            restored = [pickle.loads(pickle.dumps(split)) for split in plan.splits()]
            actual = pa.Table.from_batches(builder.new_read().read(restored, ordered=True))
            assert actual.column("id").to_pylist() == expected


def test_balanced_primary_key_shards_keep_buckets_intact(tmp_path):
    warehouse = str(tmp_path)
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": warehouse})
    ctx.sql("CREATE SCHEMA paimon.pkpos")
    ctx.sql("CREATE TABLE paimon.pkpos.t (id INT PRIMARY KEY, v STRING) WITH ('bucket'='2')")
    ctx.sql("INSERT INTO paimon.pkpos.t VALUES (1, 'a'), (2, 'b'), (3, 'c')")
    builder = PaimonCatalog({"warehouse": warehouse}).get_table("pkpos.t").new_read_builder()
    with pytest.raises(NotImplementedError, match="append tables"):
        builder.new_scan().with_row_position_slice(0, 1)

    buckets = builder.new_scan().plan().group_by_bucket()
    for index in range(2):
        plan = builder.new_scan().with_shard(index, 2, balanced=True).plan()
        assert plan.file_paths() == buckets[index].file_paths()


def test_incremental_row_positions_use_combined_delta_batch():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_de_position_table(warehouse)
        builder = table.new_read_builder().with_projection(["id"])
        for scan, expected in (
            (builder.new_incremental_scan(0, 2).with_row_position_slice(2, 5), [2, 3, 4]),
            (builder.new_incremental_scan(1, 2).with_row_position_slice(1, 3), [4, 5]),
            (builder.new_incremental_scan(0, 2).with_shard(1, 4, balanced=True), [2, 3]),
        ):
            plan = scan.plan()
            assert plan.snapshot_id() == 2
            restored = [pickle.loads(pickle.dumps(split)) for split in plan.splits()]
            assert pa.Table.from_batches(builder.new_read().read(restored)).column("id").to_pylist() == expected
            assert [s.serialize() for s in scan.plan().splits()] == [
                s.serialize() for s in plan.splits()]
        builder.with_row_ranges([(1, 3)]).with_limit(2)
        plan = builder.new_incremental_scan(0, 2).with_row_position_slice(2, 5).plan()
        assert pa.Table.from_batches(builder.new_read().read(plan.splits())).column("id").to_pylist() == [2, 3]


@pytest.mark.parametrize("window,snapshot,expected", [
    ("0,100", 1, [dict(id=1, name="a")]),
    ("100,200", 2, [dict(id=2, name="b"), dict(id=3, name="c")]),
    ("100,150", 1, []),
    ("100,100", None, []),
])
@pytest.mark.parametrize("mode", ["default", "incremental"])
def test_numeric_timestamp_window_options_use_core_scan(tmp_path, window, snapshot, expected, mode):
    from pathlib import Path

    _make_two_snapshot_table(str(tmp_path))
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("tdb.t")
    for identifier, timestamp in [(1, 100), (2, 200)]:
        path = Path(table.location()) / "snapshot" / ("snapshot-%s" % identifier)
        data = json.loads(path.read_text())
        data["timeMillis"] = timestamp
        path.write_text(json.dumps(data))
    builder = table.new_read_builder({"scan.mode": mode, "incremental-between-timestamp": window})
    plan = builder.new_scan().plan()
    assert plan.snapshot_id() == snapshot
    batches = list(builder.new_read().read(plan.splits()))
    actual = [row for batch in batches for row in batch.to_pylist()]
    assert sorted(actual, key=lambda row: row["id"]) == expected


def _read_partition_ids(builder, plan):
    return sorted(row["id"] for batch in builder.new_read().read_arrow(plan.splits())
                  for row in batch.to_pylist())


@pytest.mark.parametrize("selector_first", [False, True])
def test_explicit_partition_selector_is_independent_from_the_row_filter(selector_first):
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_partitioned_table(warehouse)
        builder = table.new_read_builder().with_projection(["id"])
        selector = {"method": "in", "field": "dt", "literals": ["p1", "p2"]}
        row_filter = {"method": "equal", "field": "dt", "literals": ["p2"]}
        if selector_first:
            builder.with_partition_filter(selector).with_filter(row_filter)
        else:
            builder.with_filter(row_filter).with_partition_filter(selector)
        assert _read_partition_ids(builder, builder.new_scan().plan()) == [3]
        # A scan-only constraint must not be applied as a reader residual.
        selector_only = table.new_read_builder().with_projection(["id"]).with_partition_filter(selector)
        all_rows = table.new_read_builder().new_scan().plan()
        assert _read_partition_ids(selector_only, all_rows) == [1, 2, 3, 4]
        assert _read_partition_ids(selector_only, selector_only.new_scan().plan()) == [1, 2, 3]
        # The normal partition predicate must also apply with independent splits.
        normal = table.new_read_builder().with_projection(["id"]).with_filter(row_filter)
        assert _read_partition_ids(normal, all_rows) == [3]


def test_format_table_partition_selector_overrides_pruning_only(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.rdb")
    ctx.sql("CREATE TABLE paimon.rdb.ft (id INT, dt STRING) PARTITIONED BY (dt) "
            "WITH ('type'='format-table', 'file.format'='parquet')")
    ctx.sql("INSERT INTO paimon.rdb.ft VALUES (1, 'a'), (2, 'b')")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("rdb.ft")
    reader = table.new_read_builder().with_projection(["id"])
    builder = table.new_read_builder().with_projection(["id"])
    builder.with_filter({"method": "equal", "field": "dt", "literals": ["a"]})
    builder.with_partition_filter({"method": "equal", "field": "dt", "literals": ["b"]})
    plan = builder.new_scan().plan()
    assert _read_partition_ids(reader, plan) == [2]
    assert _read_partition_ids(builder, plan) == []
    assert _read_partition_ids(builder, reader.new_scan().plan()) == [1]
    with pytest.raises(ValueError, match="only partition keys"):
        builder.with_partition_filter({"method": "equal", "field": "id", "literals": [1]})
    builder.with_partition_filter(None)
    assert _read_partition_ids(reader, builder.new_scan().plan()) == [1]


def test_partition_selector_replacement_clear_validation_and_case_sensitivity():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_partitioned_table(warehouse)
        builder = table.new_read_builder().with_projection(["id"]).with_case_sensitive(False)
        def selector(value):
            return {"method": "equal", "field": "DT", "literals": [value]}
        builder.with_partition_filter(selector("p1"))
        scan = builder.new_scan()
        builder.with_partition_filter(selector("p2"))
        assert _read_partition_ids(builder, scan.plan()) == [1, 2]
        assert _read_partition_ids(builder, builder.new_scan().plan()) == [3]
        with pytest.raises(ValueError, match="only partition keys"):
            builder.with_partition_filter({"method": "or", "children": [
                selector("p3"), {"method": "equal", "field": "id", "literals": [4]}]})
        assert _read_partition_ids(builder, builder.new_scan().plan()) == [3]
        builder.with_partition_filter(None)
        assert _read_partition_ids(builder, builder.new_scan().plan()) == [1, 2, 3, 4]
        with pytest.raises(ValueError):
            table.new_read_builder().with_partition_filter(selector("p1"))


def test_partition_selector_survives_incremental_and_stream_scan_capture():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_partitioned_table(warehouse)
        builder = table.new_read_builder().with_projection(["id"]).with_partition_filter(
            {"method": "equal", "field": "dt", "literals": ["p1"]})
        incremental = builder.new_incremental_scan(0, 1)
        stream = builder.new_stream_scan()
        builder.with_partition_filter({"method": "equal", "field": "dt", "literals": ["p3"]})
        assert _read_partition_ids(builder, incremental.plan()) == [1, 2]
        assert _read_partition_ids(builder, stream.plan()) == [1, 2]
        assert stream.checkpoint() == 2
        stream.restore(1)
        assert _read_partition_ids(builder, stream.plan()) == [1, 2]


def test_conflicting_explicit_selector_and_ordinary_partition_filter_return_no_rows():
    with tempfile.TemporaryDirectory() as warehouse:
        table = _make_partitioned_table(warehouse)
        builder = table.new_read_builder().with_projection(["id"]).with_limit(1)
        builder.with_partition_filter({"method": "equal", "field": "dt", "literals": ["p1"]})
        builder.with_filter({"method": "equal", "field": "dt", "literals": ["p3"]})
        assert _read_partition_ids(builder, builder.new_scan().plan()) == []


@pytest.mark.parametrize("kind", ["btree", "bitmap"])
@pytest.mark.parametrize("key, needle", [("id", 1), ("name", "a")])
def test_indexed_lookup_requires_exact_snapshot_coverage(tmp_path, kind, key, needle):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.rdb")
    ctx.sql("CREATE TABLE paimon.rdb.t (id INT, name STRING) WITH ("
            "'bucket'='-1', 'data-evolution.enabled'='true', 'row-tracking.enabled'='true')")
    ctx.sql("INSERT INTO paimon.rdb.t (id, name) VALUES (1, 'a'), (2, 'b'), (1, 'a'), (NULL, NULL)")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("rdb.t")
    with pytest.raises(ValueError, match="complete"):
        table.new_read_builder().new_indexed_lookup(key)
    table.new_global_index_build_builder().with_index_type(kind).with_index_column(key).execute()
    lookup = table.new_read_builder().new_indexed_lookup(key)
    import pickle
    payload = pickle.dumps(lookup)
    pinned = lookup.snapshot().id
    assert not lookup.plan([]).splits()
    assert lookup.plan([needle]).used_global_index()
    assert not lookup.plan([42 if key == "id" else "absent"]).splits()
    ctx.sql("INSERT INTO paimon.rdb.t (id, name) VALUES (1, 'a')")
    with pytest.raises(ValueError, match="incomplete"):
        table.new_read_builder().new_indexed_lookup(key)
    worker_lookup = pickle.loads(payload)
    assert worker_lookup.snapshot().id == pinned
    assert worker_lookup.plan([needle]).file_paths() == lookup.plan([needle]).file_paths()
    assert pickle.loads(pickle.dumps(worker_lookup)).plan([needle]).snapshot_id() == pinned
    restored = table.new_read_builder().with_snapshot(lookup.snapshot()).new_indexed_lookup(key)
    assert restored.plan([needle]).snapshot_id() == pinned
    dtype = pa.int32() if key == "id" else pa.string()
    keys = pa.array([None, needle, needle], type=dtype)
    with pytest.raises(ValueError, match="null"):
        lookup.plan(keys)
    assert not lookup.plan(keys.slice(0, 0)).splits()
    arrow_plan = restored.plan(keys.slice(1))
    assert arrow_plan.snapshot_id() == pinned
    reader = table.new_read_builder().new_read()
    assert pa.Table.from_batches(reader.read(arrow_plan.splits()))[key].to_pylist() == [needle, needle]
    plan = lookup.plan([needle, needle])
    assert plan.snapshot_id() == pinned
    batches = table.new_read_builder().new_read().read(plan.splits())
    assert pa.Table.from_batches(batches).column(key).to_pylist() == [needle, needle]


def test_indexed_lookup_checks_previous_writer_updates(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.rdb")
    ctx.sql("CREATE TABLE paimon.rdb.t (id INT, name STRING) WITH ("
            "'bucket'='-1', 'data-evolution.enabled'='true', 'row-tracking.enabled'='true')")
    ctx.sql("INSERT INTO paimon.rdb.t (id, name) VALUES (1, 'a'), (2, 'b')")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("rdb.t")
    table.new_global_index_build_builder().with_index_type("btree").with_index_column("name").execute()
    builder = table.copy({"global-index.column-update-action": "IGNORE"}).new_batch_write_builder()
    messages = builder.new_update().update_by_arrow_with_row_id(pa.table({"_ROW_ID": [0], "name": ["c"]}))
    builder.new_commit().commit(messages)
    with pytest.raises(ValueError, match="stale"):
        table.new_read_builder().new_indexed_lookup("name")


def test_indexed_lookup_preserves_split_partitions(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.rdb")
    ctx.sql("CREATE TABLE paimon.rdb.t (id INT, p STRING) PARTITIONED BY (p) WITH ("
            "'bucket'='-1', 'data-evolution.enabled'='true', 'row-tracking.enabled'='true')")
    ctx.sql("INSERT INTO paimon.rdb.t (id, p) VALUES (1, 'a'), (2, 'b')")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("rdb.t")
    table.new_global_index_build_builder().with_index_type("btree").with_index_column("id").execute()
    plan = table.new_read_builder().new_indexed_lookup("id").plan([2])
    assert [split.partition() for split in plan.splits()] == [{"p": "b"}]


def test_indexed_lookup_restores_only_valid_state_for_its_table(tmp_path):
    import json
    import pickle

    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.rdb")
    ctx.sql("CREATE TABLE paimon.rdb.t (id INT) WITH ("
            "'bucket'='-1', 'data-evolution.enabled'='true', 'row-tracking.enabled'='true')")
    ctx.sql("INSERT INTO paimon.rdb.t (id) VALUES (1), (2)")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("rdb.t")
    table.new_global_index_build_builder().with_index_type("btree").with_index_column("id").execute()
    lookup = table.new_read_builder().new_indexed_lookup("id")
    restore, (source, state) = lookup.__reduce__()
    for changes in ({"required": []}, {"required": [{"from": 3, "to": 1}]},
                    {"entries": []}, {"uuid": "replaced"}):
        with pytest.raises(ValueError, match="lookup|Lookup"):
            restore(source, json.dumps(dict(json.loads(state), **changes)).encode())
    for options in ({"scan.file-creation-time-millis": "4102444800000"}, {"incremental-between": "1,2"}):
        view = table.new_read_builder(options).with_snapshot(lookup.snapshot()).new_indexed_lookup("id")
        for reader in (view, pickle.loads(pickle.dumps(view))):
            assert reader.plan([1]).file_paths() == lookup.plan([1]).file_paths()
            assert reader.plan([1]).snapshot_id() == lookup.snapshot().id


@pytest.mark.parametrize("kind", ["btree", "bitmap"])
def test_indexed_lookup_checks_index_key_encoding(tmp_path, kind):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.rdb")
    ctx.sql("CREATE TABLE paimon.rdb.t (id INT, name STRING) WITH ("
            "'bucket'='-1', 'data-evolution.enabled'='true', 'row-tracking.enabled'='true')")
    ctx.sql("INSERT INTO paimon.rdb.t (id, name) VALUES (1, 'a'), (2, 'b')")
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    table = catalog.get_table("rdb.t")
    table.new_global_index_build_builder().with_index_type(kind).with_index_column("id").execute()

    # Renaming preserves the field ID and encoding. Widening changes the encoding.
    catalog.alter_table("rdb.t", json.dumps([
        dict(action="renameColumn", fieldNames=["id"], newName="key_id")]))
    lookup = catalog.get_table("rdb.t").new_read_builder().new_indexed_lookup("key_id")
    catalog.alter_table("rdb.t", json.dumps([
        dict(action="updateColumnType", fieldNames=["key_id"], newDataType="BIGINT")]))
    with pytest.raises(ValueError, match="complete"):
        catalog.get_table("rdb.t").new_read_builder().new_indexed_lookup("key_id")
    assert lookup.plan([1]).splits()


def test_table_type_enum():
    from enum import Enum

    assert issubclass(TableType, Enum)
    assert [kind.name for kind in TableType] == [
        "TABLE", "FORMAT_TABLE", "MATERIALIZED_TABLE", "OBJECT_TABLE", "LANCE_TABLE", "ICEBERG_TABLE",
    ]
    for kind in TableType:
        assert TableType(kind.value.upper()) is kind
        assert pickle.loads(pickle.dumps(kind)) is kind
    assert TableType("Format-Table") is TableType.FORMAT_TABLE
    with pytest.raises(ValueError):
        TableType("unknown")


def test_format_table_type_and_uuid(tmp_path):
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.create_database("d")
    catalog.create_table(("d", "fmt"), json.dumps({
        "fields": [{"id": 0, "name": "id", "type": "INT"}],
        "partitionKeys": [], "primaryKeys": [],
        "options": {"type": "FORMAT-TABLE", "file.format": "parquet"},
    }))
    table = catalog.get_table(("d", "fmt"))
    assert table.table_type() is TableType.FORMAT_TABLE
    assert table.uuid() == "d.fmt"


def test_table_file_io(tmp_path):
    _make_two_snapshot_table(str(tmp_path))
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    table = catalog.get_table("tdb.t")
    root = table.location() + "/snapshot"
    io = table.file_io()
    assert not io.exists(root + "/missing")
    assert not io.delete(root + "/missing")
    assert not io.delete(root + "/missing", recursive=True)
    with pytest.raises(FileNotFoundError):
        io.get_file_status(root + "/missing")
    with pytest.raises(FileNotFoundError) as exc:
        io.list_status(root + "/missing")
    assert str(exc.value) == root + "/missing"
    with pytest.raises(FileNotFoundError):
        io.new_input_stream(root + "/missing")
    with pytest.raises(IsADirectoryError):
        io.new_input_stream(root)
    status = io.get_file_status(root + "/snapshot-1")
    assert not status.is_dir and status.size > 0
    assert status.base_name == "snapshot-1"
    assert status.path in {entry.path for entry in io.list_status(root)}
    with io.new_input_stream(status.path) as stream:
        assert stream.read(1) == b"{"
        assert stream.seek(0, 2) == status.size

    path = table.location() + "/scratch"
    assert io.mkdirs(path)
    assert io.get_file_status(path).is_dir
    with io.new_output_stream(path + "/a") as stream:
        assert stream.write(b"ab") == 2
        stream.flush()
        assert stream.tell() == 2
        with catalog.file_io().new_input_stream(path + "/a") as reader:
            assert reader.read() == b"ab"
        stream.write(b"c")
    assert catalog.file_io().exists(path + "/a")
    io.copy_file(path + "/a", path + "/b")
    with pytest.raises(FileExistsError):
        io.copy_file(path + "/a", path + "/b")
    assert not io.rename(path + "/b", path + "/a")
    assert io.rename(path + "/b", path + "/c")
    with io.new_input_stream(path + "/c") as stream:
        assert stream.read() == b"abc"
    assert io.delete(path + "/a")
    assert not io.delete(path + "/a")
    assert io.delete(path, recursive=True)
    assert not io.exists(path + "/c")


def test_file_io_rejects_relative_local_paths(tmp_path):
    io = PaimonCatalog({"warehouse": str(tmp_path)}).file_io()
    source = tmp_path / "data"
    source.write_bytes(b"keep")
    for path in ["sample", "./sample", "file:sample", "x" + str(source)]:
        with pytest.raises(ValueError, match="absolute"):
            io.exists(path)
    # The first character must never be dropped to turn a relative path into
    # the absolute path of an existing file.
    relative = "x" + str(source)
    with pytest.raises(ValueError, match="absolute"):
        io.delete(relative, recursive=True)
    with pytest.raises(ValueError, match="absolute"):
        io.rename(str(source), relative)
    with pytest.raises(ValueError, match="absolute"):
        io.copy_file(relative, str(tmp_path / "other"))
    assert source.read_bytes() == b"keep"


def test_file_io_preserves_literal_siblings(tmp_path):
    import sys

    if sys.platform == "win32":
        pytest.skip("Windows normalizes trailing spaces in paths")
    io = PaimonCatalog({"warehouse": str(tmp_path)}).file_io()
    plain, spaced = tmp_path / "data", tmp_path / "data "
    plain.write_bytes(b"keep")
    spaced.write_bytes(b"other")
    (tmp_path / "link").symlink_to(plain)
    for root in [str(tmp_path), f"file://{tmp_path}"]:
        entries = {s.base_name: s for s in io.list_status(root)}
        assert entries["data"].size == 4 and entries["data "].size == 5
        assert entries["link"].size == io.get_file_status(entries["link"].path).size == 4
    for path in [str(spaced), f"file://{spaced}"]:
        with pytest.raises(ValueError, match="whitespace"):
            io.new_input_stream(path)
        with pytest.raises(ValueError, match="whitespace"):
            io.new_output_stream(path)
        with pytest.raises(ValueError, match="whitespace"):
            io.rename(path, str(tmp_path / "renamed"))
        with pytest.raises(ValueError, match="whitespace"):
            io.copy_file(str(plain), path, overwrite=True)
        with pytest.raises(ValueError, match="whitespace"):
            io.copy_file(path, str(tmp_path / "copy"))
    assert plain.read_bytes() == b"keep"
    assert spaced.read_bytes() == b"other"


def test_file_io_output_accepts_buffers(tmp_path):
    from io import BufferedWriter, TextIOWrapper

    io = PaimonCatalog({"warehouse": str(tmp_path)}).file_io()
    path = tmp_path / "buffer"
    with io.new_output_stream(str(path)) as stream:
        buf = bytearray(b"abc")
        assert stream.write(buf) == 3
        buf[0] = ord("x")
        assert stream.write(memoryview(buf)[1:]) == 2
        assert stream.tell() == 5
        with pytest.raises(TypeError):
            stream.write(3)
        with BufferedWriter(stream) as buffered:
            buffered.write(b"end")
            buffered.flush()
    assert path.read_bytes() == b"abcbcend"
    with TextIOWrapper(io.new_output_stream(str(path)), encoding="utf-8") as text:
        text.write("你好")
    assert path.read_text(encoding="utf-8") == "你好"


def test_file_io_directory_prefix_round_trip():
    io = PaimonCatalog({"warehouse": "memory:/warehouse/"}).file_io()
    directory = "memory:/warehouse/folder "
    child = directory + "/data"
    assert io.mkdirs(directory)
    assert io.exists(directory)
    assert io.get_file_status(directory).is_dir
    with io.new_output_stream(child) as stream:
        stream.write(b"hello")
    assert [s.path for s in io.list_status(directory)] == [child]
    assert not io.delete(directory)
    assert io.exists(child)
    assert io.delete(directory, recursive=True)
    assert not io.exists(directory)


def test_file_io_recursive_delete_preserves_sibling(tmp_path):
    import sys

    if sys.platform == "win32":
        pytest.skip("Windows normalizes trailing spaces in paths")
    io = PaimonCatalog({"warehouse": str(tmp_path)}).file_io()
    sibling = tmp_path / "data"
    sibling.write_bytes(b"keep")
    directory = tmp_path / "data "
    assert io.mkdirs(str(directory))
    assert io.exists(str(directory))
    assert io.get_file_status(str(directory)).is_dir
    (directory / "item").write_bytes(b"delete")
    assert not io.delete(str(directory))
    assert (directory / "item").exists()
    assert io.delete(str(directory), recursive=True)
    assert not directory.exists()
    assert not io.delete(str(directory), recursive=True)
    assert sibling.read_bytes() == b"keep"


def test_file_io_directory_rename(tmp_path):
    io = PaimonCatalog({"warehouse": str(tmp_path)}).file_io()
    src, dst = tmp_path / "item", tmp_path / "folder"
    dst.mkdir()
    assert not io.rename(str(src), str(dst))
    src.write_bytes(b"first")
    assert io.rename(str(src), str(dst))
    src.write_bytes(b"second")
    assert not io.rename(str(src), str(dst))
    assert (dst / "item").read_bytes() == b"first"
    assert src.read_bytes() == b"second"


def test_file_io_copy_preserves_target_for_invalid_source(tmp_path):
    io = PaimonCatalog({"warehouse": str(tmp_path)}).file_io()
    src, dst = tmp_path / "dir", tmp_path / "data"
    src.mkdir()
    dst.write_bytes(b"keep")
    with pytest.raises(ValueError, match="directory"):
        io.copy_file(str(src), str(dst), overwrite=True)
    assert dst.read_bytes() == b"keep"
    empty = tmp_path / "empty"
    empty.touch()
    io.copy_file(str(empty), str(dst), overwrite=True)
    assert dst.read_bytes() == b""


def test_file_io_long_copy_name(tmp_path):
    io = PaimonCatalog({"warehouse": str(tmp_path)}).file_io()
    src, dst = tmp_path / "data", tmp_path / ("x" * 220)
    src.write_bytes(b"content")
    io.copy_file(str(src), str(dst))
    assert dst.read_bytes() == b"content"
    assert set(tmp_path.iterdir()) == {src, dst}


def test_file_io_atomic_without_rename():
    root = "memory:/warehouse"
    io = PaimonCatalog({"warehouse": root}).file_io()
    assert io.mkdirs(root + "/folder")
    assert not io.try_to_write_atomic(root + "/folder", "hidden")
    assert io.get_file_status(root + "/folder").is_dir
    assert io.try_to_write_atomic(root + "/meta", "first")
    assert not io.try_to_write_atomic(root + "/meta", "second")
    io.copy_file(root + "/meta", root + "/copy")
    with io.new_input_stream(root + "/copy") as stream:
        assert stream.read() == b"first"
    payload = b"x" * (8 * 1024 * 1024) + b"end"
    with io.new_output_stream(root + "/large") as stream:
        stream.write(payload)
    with pytest.raises(FileExistsError):
        io.copy_file(root + "/large", root + "/folder")
    assert io.get_file_status(root + "/folder").is_dir
    io.copy_file(root + "/large", root + "/large-copy")
    with io.new_input_stream(root + "/large-copy") as stream:
        assert stream.read() == payload


@pytest.mark.parametrize("operation", ["rename", "copy_file", "write"])
def test_file_io_concurrent_no_overwrite(tmp_path, operation):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    io = PaimonCatalog({"warehouse": str(tmp_path)}).file_io()
    target = str(tmp_path / "published")
    sources = [tmp_path / f"source-{i}" for i in range(8)]
    for src in sources:
        src.write_bytes(src.name.encode())
    ready = Barrier(len(sources))

    def publish(src):
        ready.wait(timeout=10)
        if operation == "write":
            return io.try_to_write_atomic(target, src.name)
        if operation == "rename":
            return io.rename(str(src), target)
        try:
            io.copy_file(str(src), target)
            return True
        except FileExistsError:
            return False

    with ThreadPoolExecutor(max_workers=len(sources)) as pool:
        results = list(pool.map(publish, sources))
    assert sum(results) == 1
    winner = sources[results.index(True)]
    assert (tmp_path / "published").read_bytes() == winner.name.encode()
    for src in sources:
        assert src.exists() == (operation != "rename" or src != winner)
    if operation == "copy_file":
        other = next(src for src in sources if src != winner)
        io.copy_file(str(other), target, overwrite=True)
        assert (tmp_path / "published").read_bytes() == other.name.encode()


def test_export_arrow_stream(tmp_path):
    table = _make_table_with_data(str(tmp_path))
    builder = table.new_read_builder()
    plan = builder.new_scan().plan()
    for splits in [plan, []]:
        reader = builder.new_read().read_arrow(splits).project([("alias", ["id"])])
        with pytest.raises(NotImplementedError):
            reader.__arrow_c_stream__(object())
        with pa.RecordBatchReader.from_stream(reader) as stream:
            assert stream.schema == reader.schema
            assert stream.read_all()["alias"].to_pylist() == ([1, 2, 3] if splits else [])
        with pytest.raises(RuntimeError, match="exported"):
            reader.__arrow_c_stream__()
    reader = builder.new_read().read_arrow(plan)
    with pa.RecordBatchReader.from_stream(reader) as stream:
        reader.close()
        assert stream.read_all().num_rows == 0


def test_export_arrow_stream_renames_by_position(tmp_path):
    table = _make_table_with_data(str(tmp_path))
    builder = table.new_read_builder().with_include_row_kind(True)
    for splits in [builder.new_scan().plan(), []]:
        reader = builder.new_read().read_arrow(splits).project([("rowkind", ["rowkind"]), ("id", ["id"]), ("id", ["id"])])
        with pytest.raises(ValueError, match="one name"):
            reader.rename_columns(["id"])
        assert reader.rename_columns(["_row_kind", "id", "id"]) is reader
        with pa.RecordBatchReader.from_stream(reader) as stream:
            data = stream.read_all()
            assert data.column_names == ["_row_kind", "id", "id"]
            assert data.column(1).equals(data.column(2))
            assert data.column(1).to_pylist() == ([1, 2, 3] if splits else [])


def test_plan_summary_uses_only_selected_splits(tmp_path):
    table = _make_table_with_data(str(tmp_path))
    plan = table.new_read_builder().new_scan().plan()
    summary = plan.summary()
    assert summary.file_count == summary.split_count == 1
    assert summary.estimated_row_count == summary.estimated_merged_row_count == 3
    assert summary.total_file_size == plan[0].total_size()
    assert summary.split_size_p50 == summary.split_size_p95 == summary.total_file_size
    assert summary.level_histogram == {0: 1}
    assert summary.deletion_file_count == summary.splits_with_deletion_vectors == 0
    assert summary.splits_raw_convertible == 1
    assert not summary.has_auth
    fields = summary.to_dict()
    assert fields == _public_fields(summary)
    fields["level_histogram"].clear()
    assert summary.to_dict()["level_histogram"] == {0: 1}
    empty = plan[:0].summary()
    assert empty.split_count == empty.total_file_size == empty.split_size_p95 == 0
    assert empty.estimated_row_count == 0
    assert empty.estimated_merged_row_count is None
    assert empty.to_dict()["estimated_merged_row_count"] is None
    assert not empty.level_histogram


def test_plan_summary_distinguishes_unknown_counts_from_empty_plans(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.rdb")
    ctx.sql("CREATE TABLE paimon.rdb.ft (id INT) WITH ('type'='format-table', 'file.format'='parquet')")
    ctx.sql("INSERT INTO paimon.rdb.ft VALUES (1), (2)")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("rdb.ft")
    summary = table.new_read_builder().new_scan().plan().summary()
    assert summary.file_count > 0
    assert summary.estimated_row_count is None
    assert summary.estimated_merged_row_count is None


def test_split_raw_files_use_physical_format_and_projection(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    ctx.sql("""CREATE TABLE paimon.db.raw_files (id INT) WITH (
        'row-tracking.enabled' = 'true', 'write-only' = 'true', 'file.format' = 'orc')""")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.raw_files")
    for i, fmt in enumerate(("orc", "parquet")):
        write = table.copy({"file.format": fmt}).new_batch_write_builder()
        writer = write.new_write()
        writer.write_arrow(pa.record_batch([pa.array([i], pa.int32())], names=["id"]))
        write.new_commit().commit(writer.prepare_commit())
    plan = table.new_read_builder().new_scan().plan()
    read = table.new_read_builder().with_projection(["id"]).new_read()
    files = [f for s in plan.splits() for f in s.convert_to_raw_files()]
    assert [f.path for f in files] == [f.path for s in plan.splits() for f in read.raw_files(s)]
    assert sorted(f.file_format for f in files) == ["orc", "parquet"]
    row_ids = table.new_read_builder().with_projection(["_ROW_ID"]).new_read()
    assert all(row_ids.raw_files(s) is None for s in plan.splits())
    limited = table.new_read_builder().with_row_ranges([(1, 1)]).new_scan().plan()
    assert limited and all(read.raw_files(s) is None for s in limited.splits())


def test_raw_files_check_write_columns_after_projection_pruning(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    ctx.sql("""CREATE TABLE paimon.db.partial_files (id INT, name STRING, payload BLOB) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true', 'write-only' = 'true')""")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.partial_files")
    write = table.new_batch_write_builder()
    writer = write.new_write().with_write_type(["id", "payload"])
    writer.write_arrow(pa.record_batch([pa.array([1], pa.int32()), pa.array([b"a"], pa.large_binary())],
                                       names=["id", "payload"]))
    write.new_commit().commit(writer.prepare_commit())
    plan = table.new_read_builder().with_projection(["id"]).new_scan().plan()
    split, = plan.splits()
    assert table.new_read_builder().with_projection(["name"]).new_read().raw_files(split) is None
    assert len(table.new_read_builder().with_projection(["id"]).new_read().raw_files(split)) == 1


def test_raw_file_projection_reuses_schema_but_checks_each_split(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    names = [f"col_{i}" for i in range(256)]
    columns = ", ".join(f"{name} INT" for name in names)
    ctx.sql(f"""CREATE TABLE paimon.db.wide ({columns}) WITH (
        'row-tracking.enabled' = 'true', 'write-only' = 'true', 'file.format' = 'parquet')""")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.wide")
    write = table.new_batch_write_builder()
    writer = write.new_write()
    writer.write_arrow(pa.record_batch([pa.array([1, 2], pa.int32())] * len(names), names=names))
    write.new_commit().commit(writer.prepare_commit())
    split, = table.new_read_builder().new_scan().plan().splits()
    selected, = table.new_read_builder().with_row_ranges([(1, 1)]).new_scan().plan().splits()
    reader = table.new_read_builder().with_projection(names[::-1]).new_read()
    for source in (split, selected, split):
        files = reader.raw_files(source)
        if source is selected:
            assert files is None
        else:
            assert [f.path for f in files] == [f.path for f in source.files()]


def _raw_reader(table, *names):
    return table.new_read_builder().with_projection(list(names)).new_read()


def test_raw_files_cannot_recover_pruned_updates_from_the_base_file(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    ctx.sql("""CREATE TABLE paimon.db.t (id INT, name STRING) WITH (
        'row-tracking.enabled'='true', 'data-evolution.enabled'='true', 'write-only'='true')""")
    ctx.sql("INSERT INTO paimon.db.t (id, name) VALUES (1, 'old')")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.t")
    write = table.new_batch_write_builder()
    messages = write.new_update().update_by_arrow_with_row_id(pa.table({"_ROW_ID": [0], "name": ["new"]}))
    write.new_commit().commit(messages)
    split, = table.new_read_builder().with_projection(["id"]).new_scan().plan().splits()
    assert len(split.files()) == 1
    for source in (split, pickle.loads(pickle.dumps(split))):
        assert _raw_reader(table, "id").raw_files(source)
        assert _raw_reader(table, "name").raw_files(source) is None


def test_raw_files_check_nested_updates_against_row_leaves(tmp_path):
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.create_database("db")
    profile = dict(type="ROW", fields=[dict(id=2, name="age", type="INT"), dict(id=3, name="city", type="STRING")])
    options = {"row-tracking.enabled": "true", "data-evolution.enabled": "true", "write-only": "true"}
    schema = dict(fields=[dict(id=0, name="id", type="INT"), dict(id=1, name="profile", type=profile)],
                  primaryKeys=[], partitionKeys=[], options=options)
    catalog.create_table("db.t", json.dumps(schema))
    table = catalog.get_table("db.t")
    write = table.new_batch_write_builder()
    writer = write.new_write()
    writer.write_arrow(pa.record_batch({"id": pa.array([1], pa.int32()),
                                       "profile": pa.array([{"age": 20, "city": "Paris"}],
                                                           pa.struct([("age", pa.int32()), ("city", pa.string())]))}))
    write.new_commit().commit(writer.prepare_commit())
    split, = table.new_read_builder().new_scan().plan().splits()
    reader = _raw_reader(table, "profile")
    assert reader.raw_files(split)
    restore, (raw,) = split.__reduce__()
    state = json.loads(raw)
    # Model an update file aligned with the base but covering a single leaf.
    state["data_files"].append(dict(state["data_files"][0], _WRITE_COLS=["profile.age"]))
    updated = restore(json.dumps(state).encode())
    assert reader.raw_files(updated) is None
    assert len(_raw_reader(table, "id").raw_files(updated)) == 1


def test_raw_files_require_physical_columns_in_partial_append_and_format_tables(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    ctx.sql("CREATE TABLE paimon.db.t (id INT, name STRING, pt STRING) PARTITIONED BY (pt)")
    table = catalog.get_table("db.t")
    write = table.new_batch_write_builder()
    writer = write.new_write().with_write_type(["id", "pt"])
    writer.write_arrow(pa.record_batch({"id": pa.array([1], pa.int32()), "pt": ["a"]}))
    write.new_commit().commit(writer.prepare_commit())
    split, = table.new_read_builder().new_scan().plan().splits()
    assert _raw_reader(table, "name").raw_files(split) is None
    assert _raw_reader(table, "id").raw_files(split)
    restore, (raw,) = split.__reduce__()
    state = json.loads(raw)
    state["data_files"][0]["_WRITE_COLS"] = ["id"]
    assert _raw_reader(table, "pt").raw_files(restore(json.dumps(state).encode())) is None
    ctx.sql("CREATE TABLE paimon.db.ft (id INT, pt STRING) PARTITIONED BY (pt) "
            "WITH ('type'='format-table', 'file.format'='parquet')")
    ctx.sql("INSERT INTO paimon.db.ft VALUES (1, 'a')")
    table = catalog.get_table("db.ft")
    split, = table.new_read_builder().new_scan().plan().splits()
    assert _raw_reader(table, "pt").raw_files(split) is None


@pytest.mark.parametrize("engine,dv", [("deduplicate", False), ("deduplicate", True), ("partial-update", False),
                                       ("aggregation", False), ("sparse-update", False)])
def test_raw_files_require_materialized_pk_rows(tmp_path, engine, dv):
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.create_database("db")
    options = {"bucket": "1", "merge-engine": engine, "write-only": "true"}
    schema = dict(fields=[dict(id=0, name="id", type="INT NOT NULL"), dict(id=1, name="v", type="INT")],
                  primaryKeys=["id"], partitionKeys=[], options=options)
    catalog.create_table("db.t", json.dumps(schema))
    table = catalog.get_table("db.t")
    write = table.new_batch_write_builder()
    writer = write.new_write()
    writer.write_arrow(pa.record_batch({"id": pa.array([1], pa.int32()), "v": pa.array([2], pa.int32())}))
    write.new_commit().commit(writer.prepare_commit())
    split, = table.new_read_builder().new_scan().plan().splits()
    # A DV scan skips unmaterialized level-zero files. Exercise the reader
    # independently with an existing split, as a worker does after transport.
    reader = _raw_reader(table.copy({"deletion-vectors.enabled": "true"}) if dv else table, "v")
    restore, (raw,) = split.__reduce__()
    state = json.loads(raw)
    state["raw_convertible"] = True
    file = state["data_files"][0]
    file["_LEVEL"] = 1
    file["_DELETE_ROW_COUNT"] = 0
    assert bool(reader.raw_files(restore(json.dumps(state).encode()))) == (engine == "deduplicate")
    file["_DELETE_ROW_COUNT"] = None
    assert reader.raw_files(restore(json.dumps(state).encode())) is None
    if dv:
        file["_DELETE_ROW_COUNT"] = 0
        file["_LEVEL"] = 0
        assert reader.raw_files(restore(json.dumps(state).encode())) is None


@pytest.mark.parametrize("column", ["payload", "attrs"])
def test_raw_files_reject_special_storage_only_for_selected_fields(tmp_path, column):
    if column == "payload":
        table = _make_variant_table_with_data(str(tmp_path))
    else:
        catalog = PaimonCatalog({"warehouse": str(tmp_path)})
        catalog.create_database("db")
        mapping = dict(type="MAP", key="STRING NOT NULL", value="STRING")
        options = {"file.format": "parquet", "fields.attrs.map.storage-layout": "shared-shredding"}
        schema = dict(fields=[dict(id=0, name="id", type="INT"), dict(id=1, name="attrs", type=mapping)],
                      primaryKeys=[], partitionKeys=[], options=options)
        catalog.create_table("db.t", json.dumps(schema))
        table = catalog.get_table("db.t")
        write = table.new_batch_write_builder()
        writer = write.new_write()
        writer.write_arrow(pa.record_batch({"id": pa.array([1], pa.int32()),
                                           "attrs": pa.array([[("k", "v")]], pa.map_(pa.string(), pa.string()))}))
        write.new_commit().commit(writer.prepare_commit())
    split, = table.new_read_builder().new_scan().plan().splits()
    assert _raw_reader(table, column).raw_files(split) is None
    assert _raw_reader(table, "id").raw_files(split)
