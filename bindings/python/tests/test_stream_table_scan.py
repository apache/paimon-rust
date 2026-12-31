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

"""Stateful core streaming through the Python wrapper."""

import asyncio
import copy
import gc
import weakref
from pathlib import Path

import pyarrow as pa
import pytest

from pypaimon_rust import PaimonCatalog, StreamTableScan
from pypaimon_rust.datafusion import SQLContext


def _create_table(tmp_path, name):
    options = {"warehouse": str(tmp_path)}
    ctx = SQLContext()
    ctx.register_catalog("paimon", options)
    ctx.sql("CREATE SCHEMA paimon.snapdb")
    # These cursor tests require one APPEND snapshot per prepared batch.
    ctx.sql(f"CREATE TABLE paimon.snapdb.{name} (id INT, value INT, PRIMARY KEY (id)) "
            "WITH ('bucket'='4', 'changelog-producer'='input', 'write-only'='true', "
            "'source.split.target-size'='1 b', 'source.split.open-file-cost'='1 b')")
    return PaimonCatalog(options).get_table(f"snapdb.{name}")


def _write(table, value):
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    writer.write_arrow(pa.record_batch({'id': pa.array(range(32), type=pa.int32()),
                                 'value': pa.array(range(value, value + 32), type=pa.int32())}))
    builder.new_commit().commit(writer.prepare_commit())
    writer.close()


@pytest.fixture
def table(tmp_path):
    table = _create_table(tmp_path, "t")
    for value in (100, 200):
        _write(table, value)
    return table


def _rows(builder, plan):
    return sorted((row['id'], row['value'])
                  for batch in builder.new_read().read(plan.splits()) for row in batch.to_pylist())


@pytest.mark.parametrize('follow_up', [False, True])
def test_cursor_restore_and_initial_vs_follow_up(table, follow_up):
    builder = table.new_read_builder()
    scan = builder.new_stream_scan()
    assert isinstance(scan, StreamTableScan)
    assert scan.checkpoint() is None
    if follow_up:
        scan.restore(1)
    plan = scan.plan()
    expected_id = 1 if follow_up else 2
    assert plan.snapshot_id() == expected_id
    stats = plan.stats()
    assert stats.manifest_entries_read == stats.final_files == (4 if follow_up else 8)
    assert stats.final_splits == len(plan.splits())
    assert stats.planned_data_file_bytes > 0
    assert _rows(builder, plan) == [(i, (100 if follow_up else 200) + i) for i in range(32)]
    assert all(split.is_streaming() == follow_up for split in plan.splits())
    assert scan.checkpoint() == expected_id + 1
    if follow_up:
        assert scan.plan().snapshot_id() == 2
    assert scan.plan() is None
    assert scan.checkpoint() == 3
    scan.restore(1)
    assert scan.plan().snapshot_id() == 1
    scan.restore(None)
    assert scan.plan().snapshot_id() == 2


@pytest.mark.parametrize('follow_up', [False, True])
def test_bucket_callback_replacement_clearing_and_shard(table, follow_up):
    builder = table.new_read_builder()
    scan = builder.new_stream_scan().with_bucket_filter(lambda bucket: False)
    scan.restore(2 if follow_up else None)
    plan = scan.plan()
    assert plan is None if follow_up else plan.splits() == []
    scan.with_bucket_filter(lambda bucket: bucket % 2 == 0)
    scan.restore(2 if follow_up else None)
    selected_rows = _rows(builder, scan.plan())
    assert 0 < len(selected_rows) < 32
    shard = builder.new_stream_scan().with_shard(0, 2)
    shard.restore(2 if follow_up else None)
    assert selected_rows == _rows(builder, shard.plan())
    scan.with_bucket_filter(None)
    scan.restore(2 if follow_up else None)
    assert len(_rows(builder, scan.plan())) == 32
    union = []
    for index in range(2):
        shard = builder.new_stream_scan().with_shard(index, 2)
        shard.restore(2 if follow_up else None)
        union.extend(_rows(builder, shard.plan()))
    assert sorted(union) == [(i, 200 + i) for i in range(32)]


@pytest.mark.parametrize('bound_method', [False, True])
def test_bucket_callback_owner_cycle_is_collected(table, bound_method):
    class Owner:
        def __init__(self):
            self.scan = table.new_stream_scan()
            self.scan.with_bucket_filter(self.select if bound_method else self)

        def select(self, bucket):
            return True

        def __call__(self, bucket):
            return self.select(bucket)

    owner = Owner()
    reference = weakref.ref(owner)
    # A live owner must keep the callback and its scan usable during GC.
    gc.collect()
    assert owner.scan.plan().snapshot_id() == 2
    del owner
    gc.collect()
    assert reference() is None


@pytest.mark.parametrize('clear', [False, True])
def test_bucket_callback_owner_is_released_on_replacement(table, clear):
    class Owner:
        def select(self, bucket):
            gc.collect()
            return True

    owner = Owner()
    reference = weakref.ref(owner)
    scan = table.new_stream_scan().with_bucket_filter(owner.select)
    del owner
    gc.collect()
    assert reference() is not None
    assert scan.plan().snapshot_id() == 2
    scan.with_bucket_filter(None if clear else lambda bucket: True)
    gc.collect()
    assert reference() is None
    scan.restore(None)
    assert scan.plan().snapshot_id() == 2


@pytest.mark.parametrize("start", ["initial", "restore", "from-snapshot"])
def test_callback_exception_preserves_identity_and_checkpoint(table, start):
    calls = []
    failure = LookupError('bucket callback failed')

    def select(bucket):
        calls.append(bucket)
        if len(calls) == 2:
            raise failure
        return True

    options = {"scan.mode": "from-snapshot", "scan.snapshot-id": "1"} if start == "from-snapshot" else {}
    scan = table.new_read_builder(options).new_stream_scan().with_bucket_filter(select)
    if start == "restore":
        scan.restore(1)
    with pytest.raises(LookupError) as caught:
        scan.plan()
    assert caught.value is failure
    assert len(calls) == 2
    assert scan.checkpoint() == (1 if start == "restore" else None)
    assert scan.plan().snapshot_id() == (2 if start == "initial" else 1)


def test_failed_plan_capture_keeps_snapshot_retryable(tmp_path):
    options = {"warehouse": str(tmp_path)}
    ctx = SQLContext()
    ctx.register_catalog("paimon", options)
    ctx.sql("CREATE SCHEMA paimon.db")
    ctx.sql("CREATE TABLE paimon.db.t (id INT) WITH ('write-only'='true')")
    ctx.sql("INSERT INTO paimon.db.t VALUES (1)")
    ctx.sql("ALTER TABLE paimon.db.t ADD COLUMN v INT")
    table = PaimonCatalog(options).get_table("db.t")
    scan = table.new_stream_scan()
    scan.restore(1)

    # The core plan can select snapshot 1, but capturing its file columns needs schema 0.
    schema = Path(table.location()) / "schema" / "schema-0"
    original = schema.read_bytes()
    try:
        schema.write_bytes(b"{")
        with pytest.raises(ValueError, match="Failed to parse schema file"):
            scan.plan()
        assert scan.checkpoint() == 1
    finally:
        schema.write_bytes(original)
    assert scan.plan().snapshot_id() == 1
    assert scan.checkpoint() == 2


@pytest.mark.parametrize('follow_up', [False, True])
def test_projection_and_predicate_come_from_read_builder(table, follow_up):
    builder = (table.new_read_builder().with_projection(['value']).with_filter({
        'method': 'equal', 'field': 'id', 'literals': [2]}))
    scan = builder.new_stream_scan()
    scan.restore(1 if follow_up else None)
    plan = scan.plan()
    assert [row for batch in builder.new_read().read(plan.splits()) for row in batch.to_pylist()] == [
        {'value': 102 if follow_up else 202}]


def test_consumer_is_only_persisted_by_explicit_acknowledgement(table):
    first = table.new_stream_scan().with_consumer_id('job')
    first.restore(1)
    assert first.plan().snapshot_id() == 1
    # Planning alone does not persist a consumer.
    unacknowledged = table.new_stream_scan().with_consumer_id('job')
    assert unacknowledged.plan().snapshot_id() == 2
    assert not unacknowledged.plan()
    first.notify_checkpoint_complete(first.checkpoint())
    resumed = table.new_stream_scan().with_consumer_id('job')
    plan = resumed.plan()
    assert plan.snapshot_id() == 2
    assert all(split.is_streaming() for split in plan.splits())
    assert resumed.checkpoint() == 3


def test_stream_sync_acknowledges_on_resume_and_discards_on_restore_or_close(table):
    scan = table.new_stream_scan().with_consumer_id("sync")
    consumer = table.consumer_manager()
    scan.next_snapshot_id = 1
    assert scan.poll_interval == 1.0
    scan.poll_interval = 0.01
    plans = scan.stream_sync()
    try:
        assert next(plans).snapshot_id() == 1
        assert scan.next_snapshot_id == scan.checkpoint() == 2
        assert consumer.get("sync") is None
        scan.restore(1)
        assert next(plans).snapshot_id() == 1
        assert consumer.get("sync") is None
        assert next(plans).snapshot_id() == 2
        assert consumer.get("sync") == 2
        assert copy.copy(scan).poll_interval == 0.01
        scan.close()
        scan.close()
        with pytest.raises(RuntimeError, match="closed"):
            next(plans)
        assert consumer.get("sync") == 2
        with pytest.raises(RuntimeError, match="closed"):
            scan.next_snapshot_id = 1
        with pytest.raises(RuntimeError, match="closed"):
            scan.notify_checkpoint_complete(3)
    finally:
        plans.close()
        scan.close()


@pytest.mark.parametrize("close_first", [False, True])
def test_new_iterator_does_not_acknowledge_another_iterators_plan(table, close_first):
    scan = table.new_stream_scan().with_consumer_id("async")
    scan.restore(1)

    async def consume():
        first = scan.stream()
        async for plan in first:
            assert plan.snapshot_id() == 1
            break
        if close_first:
            await first.aclose()
        second = scan.stream()
        try:
            assert (await second.__anext__()).snapshot_id() == 2
            assert table.consumer_manager().get("async") is None
        finally:
            await first.aclose()
            await second.aclose()

    asyncio.run(consume())
    scan.close()


def test_sync_iterator_switch_does_not_acknowledge_an_abandoned_plan(table):
    scan = table.new_stream_scan().with_consumer_id("sync")
    scan.restore(1)
    first = scan.stream_sync()
    second = scan.stream_sync()
    try:
        assert next(first).snapshot_id() == 1
        assert next(second).snapshot_id() == 2
        assert table.consumer_manager().get("sync") is None
    finally:
        first.close()
        second.close()
        scan.close()


def test_new_iterator_retries_a_failed_acknowledgement_after_resume(table, monkeypatch):
    scan = table.new_stream_scan().with_consumer_id("retry")
    scan.restore(1)
    plans = scan.stream_sync()
    assert next(plans).snapshot_id() == 1

    def unavailable(self, checkpoint):
        raise OSError("consumer unavailable")

    with monkeypatch.context() as patch:
        patch.setattr(StreamTableScan, "notify_checkpoint_complete", unavailable)
        with pytest.raises(OSError, match="consumer unavailable"):
            next(plans)
    assert table.consumer_manager().get("retry") is None
    retry = scan.stream_sync()
    try:
        assert next(retry).snapshot_id() == 2
        assert table.consumer_manager().get("retry") == 2
    finally:
        retry.close()
        scan.close()


@pytest.mark.parametrize("action", ["restore", "close"])
def test_bucket_callback_invalidates_in_flight_plan(table, action):
    scan = table.new_stream_scan()

    def select(bucket):
        if action == "restore":
            scan.restore(1)
        else:
            scan.close()
        return True

    scan.with_bucket_filter(select)
    with pytest.raises(RuntimeError, match="restored during planning" if action == "restore" else "closed"):
        scan.plan()
    if action == "restore":
        assert scan.next_snapshot_id == 1
        assert scan.with_bucket_filter().plan().snapshot_id() == 1
    else:
        assert scan.checkpoint() is None
    scan.close()


def test_empty_poll_retries_failed_consumer_write(table, monkeypatch):
    scan = table.new_stream_scan().with_consumer_id("filtered").with_bucket_filter(lambda _: False)
    scan.restore(1)
    scan.poll_interval = 0.01

    def unavailable(self, checkpoint):
        raise OSError("consumer unavailable")

    async def stop(delay):
        assert delay == 0.01
        raise asyncio.CancelledError

    async def consume():
        with monkeypatch.context() as patch:
            patch.setattr(StreamTableScan, "notify_checkpoint_complete", unavailable)
            with pytest.raises(OSError, match="consumer unavailable"):
                await scan.stream().__anext__()
        assert scan.checkpoint() == 3
        assert table.consumer_manager().get("filtered") is None
        monkeypatch.setattr(asyncio, "sleep", stop)
        with pytest.raises(asyncio.CancelledError):
            await scan.stream().__anext__()
        assert table.consumer_manager().get("filtered") == 3

    asyncio.run(consume())
    scan.close()


def test_missing_checkpoint_waits_then_rejects_out_of_range(table):
    scan = table.new_read_builder().with_limit(0).new_stream_scan()
    scan.restore(12345)
    for _ in range(15):
        assert scan.plan() is None
        assert scan.checkpoint() == 12345
    with pytest.raises(ValueError, match='outside the available snapshots'):
        scan.plan()
    assert scan.checkpoint() == 12345


def test_invalid_configuration_keeps_the_scan_usable(table):
    scan = table.new_stream_scan()
    for value in [0, -1]:
        with pytest.raises(ValueError, match='snapshot id'):
            scan.restore(value)
    for index, count in [(0, 0), (2, 2)]:
        with pytest.raises(ValueError, match='shard'):
            scan.with_shard(index, count)
    with pytest.raises(TypeError, match='callable'):
        scan.with_bucket_filter(42)
    for value in ['', '.', '..', 'x/../../snapshot/snapshot-1', r'x\y']:
        with pytest.raises(ValueError, match='consumer id'):
            scan.with_consumer_id(value)
    assert scan.plan().snapshot_id() == 2


def test_read_builder_options_start_stream_scans_at_the_first_plan(tmp_path, table):
    following = {'scan.mode': 'from-snapshot', 'scan.snapshot-id': '3'}
    earlier = {'scan.mode': 'from-timestamp', 'scan.timestamp-millis': '1'}
    for options in (following, earlier):
        with pytest.raises(ValueError, match='did not resolve'):
            table.new_read_builder(options).new_scan()

    plan = table.new_read_builder(earlier).new_stream_scan().plan()
    assert plan.snapshot_id() == 1
    assert all(split.is_streaming() for split in plan.splits())

    builder = table.new_read_builder({'scan.mode': 'from-snapshot-full', 'scan.snapshot-id': '1'})
    scan = builder.new_stream_scan()
    plan = scan.plan()
    assert plan.snapshot_id() == 1
    assert not any(split.is_streaming() for split in plan.splits())
    assert _rows(builder, plan) == [(i, 100 + i) for i in range(32)]
    plan = scan.plan()
    assert plan.snapshot_id() == 2
    assert _rows(builder, plan) == [(i, 200 + i) for i in range(32)]

    builder = table.new_read_builder(following)
    scan = builder.new_stream_scan()
    assert scan.plan() is None
    assert scan.checkpoint() == 3
    _write(table, 300)
    plan = scan.plan()
    assert plan.snapshot_id() == 3
    assert all(split.is_streaming() for split in plan.splits())
    assert _rows(builder, plan) == [(i, 300 + i) for i in range(32)]

    snapshot_dir = tmp_path / 'snapdb.db' / 't' / 'snapshot'
    (snapshot_dir / 'snapshot-1').unlink()
    (snapshot_dir / 'EARLIEST').write_text('2')
    expired = table.new_read_builder({'scan.mode': 'from-snapshot', 'scan.snapshot-id': '1'})
    with pytest.raises(ValueError, match='did not resolve'):
        expired.new_incremental_scan(1, 2)
    assert expired.new_stream_scan().plan().snapshot_id() == 2


def test_read_builder_options_start_stream_scans_on_an_empty_table(tmp_path):
    empty = _create_table(tmp_path, "empty")
    builder = empty.new_read_builder({'scan.mode': 'from-snapshot-full', 'scan.snapshot-id': '1'})
    with pytest.raises(ValueError, match='did not resolve'):
        builder.new_scan()
    scan = builder.new_stream_scan()
    assert scan.plan() is None
    _write(empty, 100)
    plan = scan.plan()
    assert plan.snapshot_id() == 1
    assert not any(split.is_streaming() for split in plan.splits())
    assert _rows(builder, plan) == [(i, 100 + i) for i in range(32)]
    assert scan.checkpoint() == 2


def test_snapshot_reader_is_an_internal_component():
    import pypaimon_rust
    assert not hasattr(pypaimon_rust, 'SnapshotReader')
    assert not hasattr(pypaimon_rust.datafusion, 'SnapshotReader')
    assert not hasattr(pypaimon_rust.Table, 'new_snapshot_reader')
    assert not hasattr(pypaimon_rust.ReadBuilder, 'new_snapshot_reader')


@pytest.mark.parametrize('follow_up', [False, True])
def test_copy_has_independent_progress_and_bucket_callback(table, follow_up):
    builder = table.new_read_builder()
    original = builder.new_stream_scan().with_bucket_filter(lambda bucket: bucket % 2 == 0)
    original.restore(1 if follow_up else None)
    copied = copy.copy(original)
    assert copied is not original
    assert copied.checkpoint() == original.checkpoint()
    copied.with_bucket_filter(lambda bucket: bucket % 2 == 1)
    first = original.plan()
    assert copied.checkpoint() == (1 if follow_up else None)
    second = copied.plan()
    expected = 100 if follow_up else 200
    assert sorted(_rows(builder, first) + _rows(builder, second)) == [
        (i, expected + i) for i in range(32)]
    original.restore(1)
    assert copied.checkpoint() == (2 if follow_up else 3)
    assert original.checkpoint() == 1


@pytest.mark.parametrize('bound_method', [False, True])
def test_copy_owns_independent_callback_references_and_collects_cycles(table, bound_method):
    class Owner:
        def __init__(self):
            self.scan = table.new_stream_scan().with_bucket_filter(self.select if bound_method else self)
            self.copied = copy.copy(self.scan)

        def select(self, bucket):
            gc.collect()
            return True

        def __call__(self, bucket):
            return self.select(bucket)

    owner = Owner()
    reference = weakref.ref(owner)
    gc.collect()
    assert owner.scan.plan().snapshot_id() == 2
    assert owner.copied.plan().snapshot_id() == 2
    del owner
    gc.collect()
    assert reference() is None


def test_replacing_original_callback_does_not_clear_the_copy(table):
    class Owner:
        def select(self, bucket):
            return True

    owner = Owner()
    reference = weakref.ref(owner)
    original = table.new_stream_scan().with_bucket_filter(owner.select)
    copied = copy.copy(original)
    del owner
    original.with_bucket_filter(None)
    gc.collect()
    assert reference() is not None
    assert copied.plan().snapshot_id() == 2
    copied.with_bucket_filter(None)
    gc.collect()
    assert reference() is None


def test_copy_preserves_callback_error_identity_without_sharing_configuration(table):
    failure = LookupError('copied bucket callback failure')

    def select(bucket):
        raise failure

    original = table.new_stream_scan().with_bucket_filter(select)
    copied = copy.copy(original)
    with pytest.raises(LookupError) as caught:
        copied.plan()
    assert caught.value is failure
    assert copied.checkpoint() is None
    copied.with_bucket_filter(None)
    assert copied.plan().snapshot_id() == 2
    with pytest.raises(LookupError) as caught:
        original.plan()
    assert caught.value is failure
    assert original.checkpoint() is None
