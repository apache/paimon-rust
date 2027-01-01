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

import math
from pathlib import Path

import pyarrow as pa
import pytest

from pypaimon_rust import GlobalIndexResult, PaimonCatalog, Table, VectorScanPlan
from pypaimon_rust.datafusion import SQLContext


def _create_de_table(tmp_path, index_option):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    ctx.sql("CREATE TABLE paimon.db.t (id INT, embedding FLOAT[], pt INT) "
            "PARTITIONED BY (pt) WITH ('bucket'='-1', 'data-evolution.enabled'='true', "
            "'row-tracking.enabled'='true', 'global-index.enabled'='true', "
            f"{index_option})")
    return PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.t")


@pytest.fixture
def table(tmp_path):
    table = _create_de_table(tmp_path, "'vector-index.search-mode'='full'")
    _write(table, [1, 2, 3, 4], [[1, 0], [0, 1], [1, 0], None], [0, 0, 1, 1])
    return table


def _write(table, ids, vectors, partitions):
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    commit = builder.new_commit()
    try:
        writer.write_arrow(pa.record_batch([ids, vectors, partitions], schema=pa.schema([
            ('id', pa.int32()), ('embedding', pa.list_(pa.float32())), ('pt', pa.int32())])))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()


def _single(table):
    return table.new_vector_search_builder().with_vector_column('embedding').with_query_vector([1, 0]).with_limit(10)


def _assert_ranked_hits(result, ids, scores):
    rows = pa.Table.from_batches(result.new_read_builder().with_projection(['id']).read())
    assert rows.column('id').to_pylist() == ids
    assert rows.column('__paimon_search_score').to_pylist() == pytest.approx(scores)


def _de_search(table, batch):
    if batch:
        return (table.new_batch_vector_search_builder().with_vector_column('embedding')
                .with_query_vectors([[1, 0], [6, 0]]))
    return table.new_vector_search_builder().with_vector_column('embedding').with_query_vector([1, 0])


@pytest.mark.parametrize('batch', [False, True])
def test_transport_captures_search_and_empty_snapshot(table, batch):
    import pickle

    search = _de_search(table, batch).with_limit(2)
    scan = search.new_vector_search_scan()
    reader = search.new_batch_vector_search_read() if batch else search.new_vector_search_read()
    search.with_limit(1).with_snapshot(None)
    empty_scan = search.new_vector_search_scan()
    scan, reader, empty_scan = pickle.loads(pickle.dumps((scan, reader, empty_scan)))
    assert empty_scan.scan().snapshot() is None
    plan = scan.scan()
    assert plan.snapshot().id == 1
    if batch:
        planned = reader.read_batch_plan(plan)
        split_hits = reader.read_batch(iter(plan.splits()))
    else:
        planned = [reader.read_plan(plan)]
        split_hits = [reader.read(iter(plan.splits()))]
    assert [r.row_ids() for r in split_hits] == [r.row_ids() for r in planned]
    for result in planned:
        assert len(result) == 2
        assert result.is_scored() and not result.is_split_result()
        assert not result.is_empty()
        assert result.results().cardinality() == 2
        for row_id, score in result.row_ids().items():
            assert result.score_getter()(row_id) == score


@pytest.mark.parametrize("batch_pickle", [False, True])
def test_scheduler_receives_pickleable_sdk_tasks(table, batch_pickle):
    import pickle
    from pypaimon_rust import SearchTask, SearchTaskExecutor, SearchTaskResult, VectorSearchSplit

    calls = []

    class Scheduler(SearchTaskExecutor):
        def map(self, tasks, *, ordered):
            assert ordered and tasks
            assert all(type(task) is SearchTask and not task.dependencies for task in tasks)
            calls.append(len(tasks))
            if batch_pickle:
                transported = pickle.loads(pickle.dumps(tasks))
            else:
                transported = [pickle.loads(pickle.dumps(task)) for task in tasks]
            for index, task in enumerate(transported):
                assert type(task) is SearchTask
                result = task.execute()
                assert type(result) is SearchTaskResult
                yield index, pickle.loads(pickle.dumps(result))

    search = _single(table)
    plan = search.new_vector_search_scan().scan()
    assert all(isinstance(split, VectorSearchSplit) for split in plan.splits())
    reader = search.new_vector_search_read()
    hits = reader.read_plan(plan, executor=Scheduler())
    assert calls and hits.row_ids() == search.execute().row_ids()
    assert not hasattr(table, 'execute_search_task')
    with pytest.raises(TypeError, match="map"):
        reader.read_plan(plan, executor=lambda context, tasks: [])


@pytest.mark.parametrize('mode', ['missing', 'ordinal', 'duplicate', 'type', 'cleanup', 'cancel'])
def test_scheduler_failure_closes_iterator_and_preserves_cause(table, mode):
    from concurrent.futures import CancelledError

    primary = CancelledError('cancelled by worker')
    cleanup = RuntimeError('worker cleanup failed')
    closed = []

    class Scheduler:
        def map(self, tasks, ordered):
            self.tasks = tasks
            return self

        def __iter__(self):
            if mode == 'cancel':
                raise primary
            if mode == 'missing':
                return
            for i, task in enumerate(self.tasks):
                value = b'invalid result' if mode == 'type' else task.execute()
                yield (i + 1 if mode == 'ordinal' else i), value
            if mode == 'duplicate':
                yield 0, value

        def close(self):
            closed.append(True)
            if mode in ('cancel', 'type', 'cleanup'):
                raise cleanup

    search = _single(table)
    plan = search.new_vector_search_scan().scan()
    with pytest.raises((ValueError, RuntimeError, TypeError, CancelledError)) as caught:
        search.new_vector_search_read().read_plan(plan, executor=Scheduler())
    assert closed == [True]
    if mode == 'cancel':
        assert caught.value is primary
    elif mode == 'cleanup':
        assert caught.value is cleanup
    else:
        assert caught.value is not cleanup
        reasons = {'missing': 'count', 'ordinal': 'order', 'duplicate': 'order', 'type': 'SearchTaskResult'}
        assert reasons[mode] in str(caught.value)


def test_scheduler_rejects_results_from_another_search(table):
    search = _single(table)
    reader = search.new_vector_search_read()
    plan = search.new_vector_search_scan().scan()
    previous = []

    class Replay:
        def map(self, tasks, *, ordered):
            if not previous:
                previous.extend(task.execute() for task in tasks)
            return enumerate(previous)

    reader.read_plan(plan, executor=Replay())
    with pytest.raises(ValueError, match="another task"):
        reader.read_plan(plan, executor=Replay())


def test_hybrid_scheduler_keeps_first_worker_error_during_sibling_cancellation(table):
    from concurrent.futures import CancelledError
    from contextlib import contextmanager
    from threading import Barrier, Event, Lock

    failure = LookupError('worker could not read the index')
    started = Barrier(2, timeout=10)
    sibling_cancelled = Event()
    lock = Lock()
    events = []

    class Scheduler:
        @contextmanager
        def cancellation_scope(self, event):
            with lock:
                events.append(event)
            yield

        def map(self, tasks, ordered):
            if started.wait() == 0:
                return FailedResults()
            assert events[0].wait(10)
            sibling_cancelled.set()
            raise CancelledError('sibling cancelled')

    class FailedResults:
        def __iter__(self):
            raise failure

        def close(self):
            assert sibling_cancelled.wait(10)
            raise RuntimeError('late cleanup error')

    builder = table.new_hybrid_search_builder().with_limit(2)
    builder.add_vector_route('embedding', [1, 0], 2).add_vector_route('embedding', [0, 1], 2)
    with pytest.raises(LookupError) as caught:
        builder.execute(executor=Scheduler())
    assert caught.value is failure
    assert sibling_cancelled.wait(10)
    assert all(event is events[0] for event in events)


class InlineExecutor:
    def __init__(self):
        self.tasks = []

    def map(self, tasks, *, ordered):
        assert ordered
        self.tasks.extend(tasks)
        for ordinal, task in enumerate(tasks):
            yield ordinal, task.execute()


def _read_with_executor(search, plan, batch):
    executor = InlineExecutor()
    if batch:
        results = search.new_batch_vector_search_read().read_batch_plan(plan, executor=executor)
    else:
        results = [search.new_vector_search_read().read_plan(plan, executor=executor)]
    assert executor.tasks
    return results


@pytest.mark.parametrize('batch', [False, True])
def test_de_distance_range_mixed_sources(tmp_path, batch):
    table = _create_de_table(tmp_path, "'ivf-flat.metric'='l2'")
    _write(table, [1, 3, 6], [[1, 0], [3, 0], [6, 0]], [0, 0, 0])
    (table.new_global_index_build_builder().with_index_column('embedding')
     .with_index_type('ivf-flat').with_options({'dimension': '2', 'nlist': '1'}).execute())
    _write(table, [2, 5], [[2, 0], [5, 0]], [0, 0])

    # From either end, a raw hit ranks ahead of the indexed hit and another follows it.
    for limit in (None, 2):
        search = _de_search(table, batch).with_distance_range(1, 16)
        if limit is not None:
            search.with_limit(limit)
        plan = search.new_vector_search_scan().scan()
        direct = search.execute() if batch else [search.execute()]
        scheduled = _read_with_executor(search, plan, batch)
        assert [r.row_ids() for r in scheduled] == [r.row_ids() for r in direct]
        fast = search.with_option('vector-index.search-mode', 'fast').execute()
        assert len(direct) == (2 if batch else 1)
        for i, result in enumerate(direct):
            ids = [2, 3, 5] if i == 0 else [5, 3, 2]
            scores = [0.5, 1 / 5 if i == 0 else 1 / 10, 1 / 17]
            _assert_ranked_hits(result, ids[:limit], scores[:limit])
            _assert_ranked_hits(fast[i] if batch else fast, [3], [scores[1]])


def test_de_cosine_distance_range_with_filters(table):
    _write(table, [5, 6, 7], [[0, 1], [-1, 0], [0, 1]], [1, 1, 1])
    table = table.copy({'fields.embedding.index-options': '{"metric":"cosine"}'})
    # Partition pruning excludes 2, the scalar filter excludes 7, and distance excludes 3.
    result = (_de_search(table, False).with_distance_range(1, 2)
              .with_filter({'method': 'lessThan', 'field': 'id', 'literals': [7]})
              .with_partition_filter({'method': 'equal', 'field': 'pt', 'literals': [1]})
              .execute())
    _assert_ranked_hits(result, [5, 6], [0.0, -1.0])


@pytest.mark.parametrize('indexed', [False, True])
@pytest.mark.parametrize('batch', [False, True])
def test_de_distance_range_before_limit(table, indexed, batch):
    _write(table, [5, 6], [[3, 0], [4, 0]], [0, 1])
    if indexed:
        (table.new_global_index_build_builder().with_index_column('embedding')
         .with_index_type('ivf-flat').with_options({'dimension': '2', 'nlist': '1', 'metric': 'l2'})
         .execute())
        table = table.copy({'vector-index.search-mode': 'fast'})

    search = _de_search(table, batch).with_distance_range(2, 9)
    hits = search.execute()
    _assert_ranked_hits(hits[0] if batch else hits, [2, 5, 6], [1 / 3, 1 / 5, 1 / 10])
    if batch:
        assert len(hits) == 2
        _assert_ranked_hits(hits[1], [6, 5], [1 / 5, 1 / 10])

    # The first query's two nearest rows are outside the interval.
    limit_first = _de_search(table, batch).with_limit(1).with_distance_range(2, 9)
    for limited in (search.with_limit(1), limit_first):
        hits = limited.execute()
        _assert_ranked_hits(hits[0] if batch else hits, [2], [1 / 3])
        if batch:
            _assert_ranked_hits(hits[1], [6], [1 / 5])
    empty = search.with_distance_range(3, 3).execute()
    if batch:
        assert [len(r) for r in empty] == [0, 0]
    else:
        assert len(empty) == 0


def test_distance_range_preserves_double_bounds_and_negative_distances(table):
    search = _de_search(table, False)
    assert len(search.with_distance_range(-1e40, 1e40).execute()) == 3
    assert len(search.with_distance_range(min_distance=1e40).execute()) == 0
    assert len(search.with_distance_range(max_distance=-1e40).execute()) == 0
    # Rounding this upper bound to float32 would include the row at distance 2.
    assert len(search.with_distance_range(max_distance=math.nextafter(2.0, 0.0)).execute()) == 2
    hits = (search.with_option('fields.embedding.index-options', '{"metric":"inner_product"}')
            .with_distance_range(max_distance=-0.75).execute())
    assert sorted(hits.row_ids().values()) == [1.0, 1.0]


def test_de_distance_range_plan_transport_and_reuse(table):
    import pickle

    search = _de_search(table, False)
    top_k = search.new_vector_search_scan().scan()
    search.with_distance_range(min_distance=2)
    plan = search.new_vector_search_scan().scan()
    reader = search.new_vector_search_read()
    batch = _de_search(table, True).with_limit(1)
    top_k_reader = batch.new_batch_vector_search_read()
    batch.with_distance_range(0, 0)
    batch_reader = batch.new_batch_vector_search_read()
    batch_plan = batch.new_vector_search_scan().scan()
    _assert_ranked_hits(reader.read_plan(batch_plan), [2], [1 / 3])

    for source in (top_k, pickle.loads(pickle.dumps(top_k))):
        with pytest.raises(ValueError, match='with_distance_range before new_scan'):
            reader.read_plan(source)
    for source in (plan, pickle.loads(pickle.dumps(plan))):
        with pytest.raises(ValueError, match='with_distance_range before new_scan'):
            top_k_reader.read_batch_plan(source)
        _assert_ranked_hits(reader.read_plan(source), [2], [1 / 3])
        first, second = batch_reader.read_batch_plan(source)
        assert list(first.row_ids().values()) == [1.0]
        assert len(second) == 0

    explicit = VectorScanPlan(plan.splits(), plan.snapshot())
    assert reader.read_plan(explicit).row_ids() == reader.read_plan(plan).row_ids()
    assert len(top_k_reader.read_batch_plan(explicit)[0]) == 1


@pytest.fixture
def pk_table():
    fixture = Path(__file__).resolve().parents[3] / 'crates/paimon/testdata/pkvector/pk_vector_ivf_flat'
    return Table.from_path(fixture.as_uri())


@pytest.mark.parametrize("batch", [False, True])
def test_vector_search_path_follows_selected_column(pk_table, table, batch):
    pk = _de_search(pk_table, batch)
    assert pk.is_primary_key_search()
    assert not pk.with_vector_column("id").is_primary_key_search()
    assert not _de_search(table, batch).is_primary_key_search()


@pytest.mark.parametrize("batch", [False, True])
def test_primary_key_vectors_require_captured_plan(pk_table, batch):
    search = _de_search(pk_table, batch).with_limit(2)
    plan = search.new_vector_search_scan().scan()
    read = (search.new_batch_vector_search_read().read_batch if batch
            else search.new_vector_search_read().read)
    with pytest.raises(ValueError, match="captured plan"):
        read(iter(plan.splits()))
    empty = read([]) if batch else [read([])]
    assert len(empty) == (2 if batch else 1)
    assert all(result.snapshot_id() is None and not result.positions() for result in empty)


def test_full_text_search_path_before_scanning(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    ctx.sql("CREATE TABLE paimon.db.t (id INT, body STRING, other STRING, PRIMARY KEY (id)) "
            "WITH ('bucket'='1')")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.t")
    indexed = table.copy({"global-index.full-text.index-columns": "body"})
    search = indexed.new_full_text_search_builder()
    assert not search.is_primary_key_search()
    assert search.with_query("body", "needle").is_primary_key_search()
    assert not search.with_query("other", "needle").is_primary_key_search()
    assert not table.new_full_text_search_builder().with_query("body", "needle").is_primary_key_search()


def test_primary_key_full_text_splits_keep_their_snapshot(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    ctx.sql("CREATE TABLE paimon.db.t (id INT, body STRING, PRIMARY KEY (id)) "
            "WITH ('bucket'='1', 'deletion-vectors.enabled'='true', 'global-index.full-text.index-columns'='body')")
    ctx.sql("INSERT INTO paimon.db.t VALUES (1, 'needle')")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.t")
    search = table.new_full_text_search_builder().with_query('body', '{"match":{"query":"needle"}}').with_limit(2)
    scan, reader = search.new_full_text_scan(), search.new_full_text_read()
    plan = scan.scan()
    ctx.sql("INSERT INTO paimon.db.t VALUES (2, 'needle')")
    result = reader.read(iter(plan.splits()))
    assert result.snapshot_id() == plan.snapshot().id
    assert result.positions() == reader.read_plan(plan).positions()
    with pytest.raises(ValueError, match="share a captured snapshot"):
        reader.read(plan.splits() + scan.scan().splits())


def test_pk_distance_range_with_scalar_filter(pk_table):
    search = (pk_table.new_vector_search_builder().with_vector_column('embedding')
              .with_query_vector([0, 0]).with_distance_range(1, 9)
              .with_filter({'method': 'greaterThan', 'field': 'id', 'literals': [1]}))
    _assert_ranked_hits(search.execute(), [2, 3], [0.2, 0.1])
    _assert_ranked_hits(search.with_limit(1).execute(), [2], [0.2])


@pytest.mark.parametrize('batch', [False, True])
def test_pk_distance_range_and_pickled_plan(pk_table, batch):
    import pickle

    # The Java fixture stores [id, 0] for IDs 0 through 4.
    search = (pk_table.new_batch_vector_search_builder().with_query_vectors([[0, 0], [4, 0]])
              if batch else pk_table.new_vector_search_builder().with_query_vector([0, 0]))
    search.with_vector_column('embedding').with_distance_range(1, 9)
    plan = pickle.loads(pickle.dumps(search.new_vector_search_scan().scan()))
    for limit in (None, 2):
        if limit is not None:
            search.with_limit(limit)
        if batch:
            direct = search.execute()
            planned = search.new_batch_vector_search_read().read_batch_plan(plan)
        else:
            direct = [search.execute()]
            planned = [search.new_vector_search_read().read_plan(plan)]
        assert len(direct) == len(planned) == (2 if batch else 1)
        scheduled = _read_with_executor(search, plan, batch)
        assert [r.positions() for r in scheduled] == [r.positions() for r in direct]
        for i, result in enumerate(planned):
            ids = [1, 2, 3] if i == 0 else [3, 2, 1]
            scores = [0.5, 0.2, 0.1][:limit]
            restored = pickle.loads(pickle.dumps(result))
            assert restored.snapshot_id() == result.snapshot_id()
            assert restored.positions() == result.positions()
            assert restored.splits() == result.splits()
            assert result.positions() == direct[i].positions()
            assert [pos[-1] for pos in result.positions()] == pytest.approx(scores)
            _assert_ranked_hits(result, ids[:limit], scores)


@pytest.mark.parametrize('batch', [False, True])
def test_invalid_distance_range_preserves_previous_bounds(table, batch):
    search = _de_search(table, batch)
    with pytest.raises(ValueError, match='Limit must be set'):
        search.execute()
    search.with_distance_range(2, 2)
    for bounds in [(None, None), (math.nan, None), (None, math.inf), (-math.inf, None), (2, 1)]:
        with pytest.raises(ValueError):
            search.with_distance_range(*bounds)
    hits = search.execute()
    _assert_ranked_hits(hits[0] if batch else hits, [2], [1 / 3])
    with pytest.raises(ValueError, match='limit must be positive'):
        search.with_limit(0).execute()


def test_matrix_query_checks_column_before_planning(table):
    builder = _single(table).with_multi_vector([[1, 0], [0, 1]])
    for operation in (builder.new_vector_search_scan, builder.new_vector_search_read, builder.execute):
        with pytest.raises(ValueError, match="requires a MultiVector column"):
            operation()


def test_distance_range_rejects_multi_vector(table):
    vectors = [[1, 0], [0, 1]]
    with pytest.raises(NotImplementedError, match='single-vector column'):
        (table.new_vector_search_builder().with_vector_column('embedding')
         .with_multi_vector(vectors).with_distance_range(max_distance=1).execute())
    with pytest.raises(NotImplementedError, match='single-vector column'):
        (table.new_vector_search_builder().with_vector_column('embedding')
         .with_distance_range(max_distance=1).with_multi_vector(vectors).execute())


@pytest.mark.parametrize('mode', ['full', 'detail'])
@pytest.mark.parametrize('batch', [False, True])
@pytest.mark.parametrize('source', ['table', 'query', 'both'])
def test_untyped_raw_field_json_metric_and_query_precedence(table, mode, batch, source):
    import pickle
    key = 'fields.embedding.index-options'
    table_options = {'vector-index.search-mode': mode}
    if source in ('table', 'both'):
        table_options[key] = '{"metric":"cosine"}'
    configured = table.copy(table_options)
    builder = (configured.new_batch_vector_search_builder().with_query_vectors([[1, 0], [1, 0]])
               if batch else configured.new_vector_search_builder().with_query_vector([1, 0]))
    query_options = {'opaque.query.option': '{"values":[1,2]}'}
    if source in ('query', 'both'):
        query_options[key] = '{"metric":"l2"}' if source == 'both' else '{"metric":"cosine"}'
    builder.with_options(query_options).with_vector_column('embedding').with_limit(3)
    plan = pickle.loads(pickle.dumps(builder.new_vector_search_scan().scan()))
    reader = builder.new_batch_vector_search_read() if batch else builder.new_vector_search_read()
    results = reader.read_batch_plan(plan) if batch else [reader.read_plan(plan)]
    expected = [1 / 3, 1, 1] if source == 'both' else [0, 1, 1]
    for result in results:
        assert sorted(result.row_ids().values()) == pytest.approx(expected)


def test_vector_build_accepts_raw_schema_options_and_field_json(table):
    options = {
        'bucket': '-1', 'data-evolution.enabled': 'true', 'row-tracking.enabled': 'true',
        'global-index.enabled': 'true', 'vector-index.search-mode': 'full',
        'global-index.ivf-flat.index-columns': 'embedding',
        'fields.embedding.pk-vector.index.options': 'invalid replaced JSON',
        'fields.embedding.index-options': '{"dimension":2,"nlist":1,"metric":"cosine"}',
        'ivf-flat.metric': 'l2', 'opaque.future.option': 'preserved',
    }
    configured = table.copy(options)
    builder = (configured.new_global_index_build_builder().with_index_column('embedding')
               .with_index_type('ivf-flat').with_options(options))
    assert builder.plan().shards()
    assert builder.execute() > 0
    actual = _single(configured).execute().row_ids()
    assert sorted(actual.values()) == pytest.approx([0, 1, 1])


@pytest.mark.parametrize('kind', ['ivf-flat', 'diskann'])
def test_vector_build_echoed_schema_retains_source_semantics(table, kind):
    import pickle
    configured = table.copy({
        f'{kind}.dimension': '2', f'{kind}.metric': 'cosine',
        'nlist': 'ignored table property', 'vindex.build.granule.enabled': 'true',
    })
    options = configured.schema().options
    builder = (configured.new_global_index_build_builder().with_index_column('embedding')
               .with_index_type(kind))
    assert builder.plan().shards()
    builder.with_options(options)
    shards = pickle.loads(pickle.dumps(builder.plan())).shards()
    worker = configured.copy({f'{kind}.dimension': '999'})
    for shard in shards:
        assert worker.new_global_index_build_builder().build_shard(shard)
    assert builder.execute() > 0
    assert sorted(_single(configured).execute().row_ids().values()) == pytest.approx([0, 1, 1])


def test_range_build_ignores_inherited_centroid_fields(table):
    fields = {"extra_fields": '{"id":"bitmap"}'}
    options = {"ivf-flat.dimension": "2", "ivf-flat.nlist": "1", "ivf-flat.sharding": "range"}

    def builder(source):
        return source.new_global_index_build_builder().with_index_column("embedding").with_index_type("ivf-flat")

    assert builder(table.copy(fields)).with_options(options).plan().shards()
    for value in (fields["extra_fields"], "{}"):
        with pytest.raises(ValueError, match="require centroid"):
            builder(table).with_options({**options, "extra_fields": value}).plan()


def test_distributed_centroid_build_replaces_range_indexes(table):
    import pickle
    options = {'ivf-flat.dimension': '2', 'ivf-flat.nlist': '1', 'ivf-flat.metric': 'cosine'}
    builder = (table.new_global_index_build_builder().with_index_column('embedding')
               .with_index_type('ivf-flat').with_options(options))
    assert builder.execute() == 2

    builder.with_options({**options, 'ivf-flat.sharding': 'centroid', 'ivf-flat.centroid.nlist': '2'})
    plan = pickle.loads(pickle.dumps(builder.plan()))
    messages = plan.replacement_messages()
    assert len(messages) == 2
    for shard in plan.shards():
        messages.extend(builder.build_shard(shard))
    commit = table.new_batch_write_builder().new_commit()
    try:
        commit.commit(messages)
    finally:
        commit.close()
    assert sorted(_single(table).execute().row_ids().values()) == pytest.approx([0, 1, 1])


def _create_text_table(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog('paimon', {'warehouse': str(tmp_path)})
    ctx.sql('CREATE SCHEMA paimon.db')
    ctx.sql("CREATE TABLE paimon.db.texts (id INT, body STRING) WITH ("
            "'bucket'='-1','row-tracking.enabled'='true','data-evolution.enabled'='true',"
            "'global-index.enabled'='true','write-only'='true','full-text-index.search-mode'='full')")
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('db.texts')
    write = table.new_batch_write_builder()
    writer, commit = write.new_write(), write.new_commit()
    try:
        writer.write_arrow(pa.record_batch([[1, 2], ['paimon data', 'needle']], schema=pa.schema([
            ('id', pa.int32()), ('body', pa.string())])))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    return table


def test_distributed_full_text_build(tmp_path):
    import pickle
    table = _create_text_table(tmp_path).copy({'full-text-index.search-mode': 'fast'})
    builder = (table.new_global_index_build_builder().with_index_column('body')
               .with_index_type('full-text').with_options({'global-index.row-count-per-shard': '1'}))
    plan = pickle.loads(pickle.dumps(builder.plan()))
    assert [shard.row_range() for shard in plan.shards()] == [(0, 0), (1, 1)]
    worker = table.new_global_index_build_builder()
    messages = []
    for shard in plan.shards():
        messages.extend(worker.build_shard(pickle.loads(pickle.dumps(shard))))
    commit = table.new_batch_write_builder().new_commit()
    try:
        commit.commit(messages)
    finally:
        commit.close()
    result = (table.new_full_text_search_builder().with_query('body', '{"match":{"query":"needle"}}')
              .with_limit(3).execute())
    assert list(result.row_ids()) == [1]


@pytest.mark.parametrize('kind,columns', [
    ('btree', ['body', 'id']),
    ('bitmap', ['id']),
    ('fm', ['body']),
])
def test_distributed_scalar_build(tmp_path, kind, columns):
    import json
    import pickle
    from pypaimon_rust import CommitMessage

    table = _create_text_table(tmp_path)
    if kind == 'bitmap':
        assert table.new_global_index_build_builder().with_index_type(kind).with_index_column('id').execute() == 1
        catalog = PaimonCatalog({'warehouse': str(tmp_path)})
        catalog.alter_table('db.texts', json.dumps([
            dict(action='updateColumnType', fieldNames=['id'], newDataType='BIGINT')]))
        table = catalog.get_table('db.texts')

    table = table.copy({'scalar-index.search-mode': 'fast'})
    builder = (table.new_global_index_build_builder().with_index_type(kind).with_index_columns(columns)
               .with_options({'sorted-index.records-per-file': '1'}))
    plan = pickle.loads(pickle.dumps(builder.plan()))
    shards = pickle.loads(pickle.dumps(plan.shards()))
    assert [shard.row_range() for shard in shards] == [(0, 0), (1, 1)]
    messages = plan.replacement_messages()
    assert len(messages) == (1 if kind == 'bitmap' else 0)
    if messages:
        assert len(messages[0].new_files_increment().deleted_index_files()) == 1
    worker = table.new_global_index_build_builder()
    for shard in shards:
        messages.extend(worker.build_shard(shard))
    bodies = pickle.loads(pickle.dumps([message.serialize() for message in messages]))
    commit = table.new_batch_write_builder().new_commit()
    try:
        commit.commit([CommitMessage.deserialize(body) for body in bodies])
    finally:
        commit.close()
    assert not builder.plan().shards()
    read = table.new_read_builder().with_projection(['id'])
    if kind == 'fm':
        read.with_filter({'method': 'contains', 'field': 'body', 'literals': ['eed']})
    else:
        read.with_filter({'method': 'equal', 'field': 'id', 'literals': [2]})
        if kind == 'btree':
            read.with_filter({'method': 'equal', 'field': 'body', 'literals': ['needle']})
    splits = read.new_scan().plan().splits()
    assert pa.Table.from_batches(read.new_read().read(splits)).column('id').to_pylist() == [2]


@pytest.mark.parametrize('shared_json', [False, True, 'aliases'])
@pytest.mark.parametrize('declared', [False, True])
def test_full_text_json_encoded_lists_keep_raw_and_indexed_semantics(tmp_path, shared_json, declared):
    import json
    table = _create_text_table(tmp_path)
    options = {'global-index.full-text.index-columns': 'body'} if declared else {}
    if shared_json == 'aliases':
        options.update({'full-text.stop-words': json.dumps(['paimon']), 'full-text.columns': json.dumps(['body'])})
    elif shared_json:
        options['fields.body.index-options'] = json.dumps({'stop-words': ['paimon'], 'text-fields': ['body']})
    else:
        options.update({'full-text.stop-words': json.dumps(['paimon']),
                        'full-text.text-fields': json.dumps(['body'])})
    table = table.copy(options)
    search_table = table.copy({'global-index.full-text.index-columns': 'body'})

    def hits(query):
        return (search_table.new_full_text_search_builder().with_query('body', json.dumps({'match': {'query': query}}))
                .with_limit(3).execute().row_ids())

    assert len(hits('paimon')) == 0
    before = hits('data')
    assert len(before) == 1
    builder = (table.new_global_index_build_builder().with_index_column('body')
               .with_index_type('full-text').with_options(table.schema().options))
    assert builder.execute() == 1
    assert len(hits('paimon')) == 0
    assert hits('data') == before


def test_filters_accumulate_and_partition_uses_table_schema(table):
    result = (_single(table).with_filter({'method': 'greaterThan', 'field': 'id', 'literals': [1]})
              .with_filter({'method': 'lessThan', 'field': 'id', 'literals': [4]})
              .with_partition_filter({'method': 'equal', 'field': 'pt', 'literals': [1]})
              .execute())
    assert isinstance(result, GlobalIndexResult)
    assert len(result) == 1
    assert list(result.row_ids().values()) == [1.0]
    assert result.snapshot_id() == 1
    with pytest.raises(Exception, match='global row IDs'):
        result.positions()
    with pytest.raises(Exception, match='primary-key indexed splits'):
        result.splits()


@pytest.mark.parametrize('mode', ['fast', 'full', 'detail'])
@pytest.mark.parametrize('batch', [False, True])
def test_indexed_partition_filter_uses_table_field_positions(table, mode, batch):
    (table.new_global_index_build_builder().with_index_column('embedding')
     .with_index_type('ivf-flat').with_options({
         'ivf-flat.dimension': '2', 'ivf-flat.nlist': '1',
         'ivf-flat.distance.metric': 'l2'}).execute())
    (table.new_global_index_build_builder().with_index_column('id')
     .with_index_type('btree').execute())
    table = table.copy({'vector-index.search-mode': mode,
                        'global-index.filter.refine-from-data': 'false'})
    builder = (table.new_batch_vector_search_builder().with_vector_column('embedding')
               .with_query_vectors([[1, 0], [1, 0]]).with_limit(3) if batch else _single(table))
    # pt is field 2 in the table and field 0 in the partition row. An exact
    # scalar lookup must retain the matching indexed vector in either API.
    builder.with_filter({'method': 'equal', 'field': 'id', 'literals': [3]})
    builder.with_partition_filter({'method': 'equal', 'field': 'pt', 'literals': [1]})
    results = builder.execute() if batch else [builder.execute()]
    for result in results:
        assert len(result) == 1
        assert list(result.row_ids().values()) == [1.0]
        rows = pa.Table.from_batches(result.new_read_builder().with_projection(['id']).read())
        assert rows.column('id').to_pylist() == [3]


def test_constant_filters_without_a_field(table):
    search = _single(table).with_filter({'method': 'alwaysTrue', 'field': None})
    assert len(search.execute()) == 3
    search.with_partition_filter({'method': 'alwaysFalse', 'field': None})
    assert len(search.execute()) == 0


@pytest.mark.parametrize('batch', [False, True])
def test_partition_filter_rejects_data_fields(table, batch):
    builder = table.new_batch_vector_search_builder() if batch else table.new_vector_search_builder()
    with pytest.raises(Exception, match='Partition filter'):
        builder.with_partition_filter({'method': 'equal', 'field': 'id', 'literals': [1]})
    with pytest.raises(Exception, match='non-partition'):
        builder.with_partition_filter({'method': 'alwaysFalse', 'field': 'id'})
    with pytest.raises(ValueError, match='missing'):
        builder.with_filter({'method': 'equal', 'field': 'missing', 'literals': [1]})


def test_scan_read_keeps_snapshot_and_is_reusable(table):
    builder = _single(table)
    plan = builder.new_vector_search_scan().scan()
    _write(table, [5], [[1, 0]], [0])
    reader = builder.new_vector_search_read()
    result = reader.read_plan(plan)
    assert len(result) == 3
    rows = pa.Table.from_batches(result.new_read_builder().with_projection(['id']).read())
    assert rows.column_names == ['id', '__paimon_search_score']
    ids = rows.column('id').to_pylist()
    # Partition file publication determines global row IDs, so tied scores
    # may order IDs 1 and 3 either way. Both must precede the weaker hit.
    assert sorted(ids[:2]) == [1, 3]
    assert ids[2] == 2
    assert rows.column('__paimon_search_score').to_pylist() == pytest.approx([1, 1, 1 / 3])
    assert result.snapshot_id() == plan.snapshot().id == 1
    assert reader.read_plan(plan).row_ids() == result.row_ids()
    assert len(builder.execute()) == 4
    filtered = _single(table).with_filter({'method': 'equal', 'field': 'id', 'literals': [1]})
    selected = filtered.new_vector_search_read().read_plan(plan)
    assert len(selected) == 1
    assert selected.snapshot_id() == 1
    rows = pa.Table.from_batches(selected.new_read_builder().with_projection(['id']).read())
    assert rows.column('id').to_pylist() == [1]


def test_centroid_bitmap_plan_keeps_scalar_coverage_when_pickled(table):
    import pickle

    table = table.copy({'vector-index.search-mode': 'fast',
                        'scalar-index.prefilter.search-mode': 'full'})
    pt0 = {'method': 'equal', 'field': 'pt', 'literals': [0]}
    pt1 = {'method': 'equal', 'field': 'pt', 'literals': [1]}
    ivf = {'ivf-flat.dimension': '2', 'ivf-flat.nlist': '1', 'ivf-flat.metric': 'l2'}
    (table.new_global_index_build_builder().with_index_column('embedding')
     .with_index_type('ivf-flat').with_partition_filter(pt0).with_options({
         **ivf, 'ivf-flat.sharding': 'centroid', 'ivf-flat.centroid.nlist': '2',
         'extra_fields': '{"id":"bitmap"}',
     }).execute())
    (table.new_global_index_build_builder().with_index_column('embedding')
     .with_index_type('ivf-flat').with_partition_filter(pt1).with_options(ivf).execute())
    (table.new_global_index_build_builder().with_index_column('id')
     .with_index_type('btree').with_partition_filter(pt1).execute())

    builder = (_single(table).with_limit(1).with_option('centroid.nprobe', '1')
               .with_filter({'method': 'equal', 'field': 'id', 'literals': [2]}))
    plan = builder.new_vector_search_scan().scan()
    reader = builder.new_vector_search_read()
    assert len(reader.read_plan(plan)) == 0
    assert len(reader.read_plan(pickle.loads(pickle.dumps(plan)))) == 0

    rebuilt = type(plan)(plan.splits(), plan.snapshot())
    assert rebuilt.scalar_prefilter_ranges() == plan.scalar_prefilter_ranges()
    assert len(reader.read_plan(rebuilt)) == 0

    # Only an explicit override turns the filter-only rows into scoring candidates.
    scoring = type(plan)(plan.splits(), plan.snapshot(), scalar_prefilter_ranges=[])
    assert len(reader.read_plan(scoring)) == 1


def test_partial_or_retains_indexed_hits_outside_vector_candidates(tmp_path):
    table = _create_de_table(tmp_path, "'ivf-flat.metric'='l2', 'scalar-index.search-mode'='fast', "
                             "'vector-index.post-filter.candidates-factor'='1'")
    _write(table, [0, 1, 2], [[0, 1], [0.2, 0.8], [1, 0]], [0, 0, 0])
    (table.new_global_index_build_builder().with_index_column("embedding")
     .with_index_type("ivf-flat").with_options({"dimension": "2", "nlist": "1"}).execute())
    table.new_global_index_build_builder().with_index_column("id").with_index_type("btree").execute()
    indexed = {"method": "equal", "field": "id", "literals": [2]}
    missing = {"method": "isNull", "field": "embedding"}
    either = {"method": "or", "children": [indexed, missing]}

    def search(predicate):
        return (_single(table).with_query_vector([0, 1]).with_limit(1).with_filter(predicate))

    assert list(search(either).execute().row_ids()) == [2]
    guarded = {"method": "and", "children": [either, dict(indexed, literals=[1])]}
    assert not search(guarded).execute().row_ids()
    nearer = {"method": "or", "children": [indexed, dict(missing, method="isNotNull")]}
    assert list(search(nearer).execute().row_ids()) == [0]
    batch = (table.new_batch_vector_search_builder().with_vector_column("embedding")
             .with_query_vectors([[0, 1], [1, 0]]).with_limit(1).with_filter(either))
    plan = batch.new_vector_search_scan().scan()
    for results in [batch.execute(), _read_with_executor(batch, plan, True)]:
        assert [list(result.row_ids()) for result in results] == [[2], [2]]


def test_partial_or_retains_only_proven_non_null_rows(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    ctx.sql("""CREATE TABLE paimon.db.t (id INT, embedding FLOAT[], tags INT[], pt INT)
        PARTITIONED BY (pt) WITH ('bucket'='-1', 'data-evolution.enabled'='true',
        'row-tracking.enabled'='true', 'global-index.enabled'='true', 'ivf-flat.metric'='l2',
        'scalar-index.search-mode'='fast', 'vector-index.post-filter.candidates-factor'='1')""")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.t")
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    try:
        writer.write_arrow(pa.record_batch({
            "id": pa.array([0, 1, 2], pa.int32()),
            "embedding": pa.array([[0, 1], [0.2, 0.8], [1, 0]], pa.list_(pa.float32())),
            "tags": pa.array([None, [2], [7]], pa.list_(pa.int32())),
            "pt": pa.array([0, 0, 0], pa.int32()),
        }))
        builder.new_commit().commit(writer.prepare_commit())
    finally:
        writer.close()
    (table.new_global_index_build_builder().with_index_column("embedding")
     .with_index_type("ivf-flat").with_options({"dimension": "2", "nlist": "1"}).execute())
    table.new_global_index_build_builder().with_index_column("tags").with_index_type("multivalue").execute()
    member = {"method": "arrayContains", "field": "tags", "literals": [7]}
    present = {"method": "isNotNull", "field": "tags"}
    missing = {"method": "equal", "field": "id", "literals": [999]}
    either = {"method": "or", "children": [member, missing]}
    guarded = {"method": "and", "children": [present, either]}
    nested = {"method": "or", "children": [{"method": "and", "children": [present, member]}, missing]}
    for predicate in (guarded, nested):
        search = _single(table).with_query_vector([0, 1]).with_limit(1).with_filter(predicate)
        assert list(search.execute().row_ids()) == [2]

    batch = (table.new_batch_vector_search_builder().with_vector_column("embedding")
             .with_query_vectors([[0, 1], [1, 0]]).with_limit(1).with_filter(guarded)
             .with_partition_filter({"method": "equal", "field": "pt", "literals": [0]}))
    plan = batch.new_vector_search_scan().scan()
    executor = InlineExecutor()
    results = batch.new_batch_vector_search_read().read_batch_plan(plan, executor=executor)
    assert [list(result.row_ids()) for result in results] == [[2], [2]]
    # Both queries, including the fallback, run in one task.
    assert len(executor.tasks) == 1

    # The indexed id arm cannot discharge the guard for its NULL array.
    table.new_global_index_build_builder().with_index_column("id").with_index_type("btree").execute()
    either["children"] = [member, dict(missing, literals=[0]), {"method": "isNull", "field": "embedding"}]
    search = _single(table).with_query_vector([0, 1]).with_limit(1).with_filter(guarded)
    assert list(search.execute().row_ids()) == [2]

    # Evidence may come from a different OR, in either traversal order.
    unknown = {"method": "isNull", "field": "embedding"}
    by_tag = {"method": "or", "children": [member, unknown]}
    by_id = {"method": "and", "children": [present, dict(missing, literals=[2])]}
    guarded_id = {"method": "or", "children": [by_id, unknown]}
    for children in ([by_tag, guarded_id], [guarded_id, by_tag]):
        predicate = {"method": "and", "children": children}
        search = _single(table).with_query_vector([0, 1]).with_limit(1).with_filter(predicate)
        assert list(search.execute().row_ids()) == [2]

    # The tag lookup proves that row 2 has a non-null array even though the
    # complete conjunction cannot match any row.
    disjoint = {"method": "and", "children": [member, dict(missing, literals=[1])]}
    for children in ([disjoint, by_id, unknown], [by_id, disjoint, unknown]):
        predicate = {"method": "or", "children": children}
        search = _single(table).with_query_vector([0, 1]).with_limit(1).with_filter(predicate)
        assert list(search.execute().row_ids()) == [2]


def _bitmap_range_table(tmp_path, shards):
    from test_row_id_rewrite import append, ints

    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    ctx.sql("""CREATE TABLE paimon.db.t (id INT, embedding FLOAT[], pt INT, price INT, tags INT[])
        PARTITIONED BY (pt) WITH ('bucket'='-1', 'data-evolution.enabled'='true',
        'row-tracking.enabled'='true', 'global-index.enabled'='true', 'ivf-flat.metric'='l2',
        'scalar-index.search-mode'='fast', 'vector-index.post-filter.candidates-factor'='1')""")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.t")
    for start, prices in shards:
        append(table, id=ints(start, start + 1, start + 2),
               embedding=pa.array([[0, 1], [1, 0], [0.2, 0.8]], pa.list_(pa.float32())),
               pt=ints(0, 0, 0), price=ints(*prices),
               tags=pa.array([None, [7], [2]], pa.list_(pa.int32())))
        table.new_global_index_build_builder().with_index_column("price").with_index_type("bitmap").execute()
    (table.new_global_index_build_builder().with_index_column("embedding")
     .with_index_type("ivf-flat").with_options({"dimension": "2", "nlist": "1"}).execute())
    table.new_global_index_build_builder().with_index_column("id").with_index_type("btree").execute()
    table.new_global_index_build_builder().with_index_column("tags").with_index_type("multivalue").execute()
    sizes = [p.stat().st_size for p in tmp_path.rglob("bitmap-global-index-*.index")]
    assert len(sizes) == len(shards)
    return table.copy({"bitmap-index.fallback-scan-max-size": f"{max(sizes)} b",
                       "global-index.filter.refine-from-data": "false"})


@pytest.mark.parametrize("case", ["siblings", "reversed", "closed", "guard", "between_guard"])
def test_partial_or_shares_bounded_hits_across_branches(tmp_path, case):
    # Only the middle shard fits a bounded probe. Either one-sided scan
    # exceeds the budget. Row 4 is outside the ANN candidate window.
    table = _bitmap_range_table(tmp_path, [(1, [1, 2, 3]), (4, [9, 15, 30]), (7, [35, 40, 45])])

    def leaf(field, op, *values):
        return {"field": field, "method": op, "literals": list(values)}

    def both(*arms):
        return {"method": "and", "children": list(arms)}

    def either(*arms):
        return {"method": "or", "children": list(arms)}

    unknown = leaf("embedding", "isNull")
    lower = leaf("price", "greaterOrEqual", 10)
    upper = leaf("price", "lessOrEqual", 20)
    first = either(upper, unknown)
    second = either(leaf("price", "lessOrEqual", 14), leaf("id", "equal", 5))
    guard = leaf("tags", "isNotNull")
    member = both(leaf("tags", "arrayContains", 7), leaf("id", "equal", 1))
    predicate = {
        "siblings": both(lower, first, second),
        "reversed": both(lower, second, first),
        "closed": both(leaf("price", "between", 10, 25), first),
        "guard": either(both(lower, upper, guard), member, unknown),
        "between_guard": either(both(leaf("price", "between", 10, 20), guard), member, unknown),
    }[case]
    search = _single(table).with_query_vector([0, 1]).with_limit(1).with_filter(predicate)
    assert list(search.execute().row_ids()) == [4]
    batch = (table.new_batch_vector_search_builder().with_vector_column("embedding")
             .with_query_vectors([[0, 1]]).with_limit(1).with_filter(predicate))
    assert list(batch.execute()[0].row_ids()) == [4]


def test_partial_or_keeps_bitmap_range_bounds_together(tmp_path):
    # The bounded lookup needs just the first shard. The lower bound alone
    # would require both shards and exceed the fallback budget.
    table = _bitmap_range_table(tmp_path, [(1, [1, 15, 30]), (4, [35, 40, 45])])
    either = {"method": "or", "children": [
        {"method": "equal", "field": "id", "literals": [2]},
        {"method": "isNull", "field": "embedding"},
    ]}
    lower = {"method": "greaterOrEqual", "field": "price", "literals": [10]}
    upper = {"method": "lessOrEqual", "field": "price", "literals": [20]}
    between = {"method": "between", "field": "price", "literals": [10, 20]}
    partial = {"method": "or", "children": [upper, {"method": "isNull", "field": "embedding"}]}
    guarded = [lower, upper, {"method": "isNotNull", "field": "tags"},
               {"method": "or", "children": [
                   {"method": "arrayContains", "field": "tags", "literals": [7]},
                   {"method": "isNull", "field": "embedding"},
               ]}]
    for children in ([between, either], [lower, either, upper], [lower, partial], guarded):
        predicate = {"method": "and", "children": children}
        search = _single(table).with_query_vector([0, 1]).with_limit(1).with_filter(predicate)
        assert list(search.execute().row_ids()) == [1]


@pytest.mark.parametrize("index_type,other", [
    ("bitmap", None), ("fm", None), ("bitmap", "btree"), ("bitmap", "fm"),
])
def test_partial_or_exact_string_matches(tmp_path, index_type, other):
    from test_row_id_rewrite import append, ints

    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("""CREATE TABLE paimon.default.t (id INT, embedding FLOAT[], name STRING, pt INT)
        PARTITIONED BY (pt) WITH ('bucket'='-1', 'data-evolution.enabled'='true',
        'row-tracking.enabled'='true', 'global-index.enabled'='true', 'ivf-flat.metric'='l2',
        'scalar-index.search-mode'='fast', 'global-index.filter.refine-from-data'='false',
        'vector-index.post-filter.candidates-factor'='1', 'fm-index.sa-sample-rate'='1',
        'fm-index.locate-cost-ratio'='1')""")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("default.t")
    for pt, kind in enumerate([index_type, other] if other else [index_type]):
        append(table, id=ints(3 * pt, 3 * pt + 1, 3 * pt + 2),
               embedding=pa.array([[0, 1], [0.2, 0.8], [1, 0]], pa.list_(pa.float32())),
               name=pa.array(["aa", "zz", "match" if pt == 0 else "other"]), pt=ints(pt, pt, pt))
        (table.new_global_index_build_builder().with_index_column("name").with_index_type(kind)
         .with_partition_filter({"method": "equal", "field": "pt", "literals": [pt]}).execute())
    (table.new_global_index_build_builder().with_index_column("embedding")
     .with_index_type("ivf-flat").with_options({"dimension": "2", "nlist": "1"}).execute())
    if other:
        table.new_global_index_build_builder().with_index_column("id").with_index_type("btree").execute()
    cases = [("contains", "atc")]
    if index_type == "bitmap" and not other:
        cases.extend([("endsWith", "tch"), ("like", "%atc%")])
    for op, value in cases:
        leaf = {"method": op, "field": "name", "literals": [value]}
        for row_id in ([2, 5] if other else [2]):
            # A lossy reader on another partition cannot invalidate an
            # exact match, and its own non-null candidates are not proofs.
            arm = {"method": "and", "children": [
                leaf, {"method": "equal", "field": "id", "literals": [row_id]},
            ]} if other else leaf
            predicate = {"method": "or", "children": [
                arm, {"method": "isNull", "field": "embedding"},
            ]}
            search = _single(table).with_query_vector([0, 1]).with_limit(1).with_filter(predicate)
            assert list(search.execute().row_ids()) == ([2] if row_id == 2 else [])


@pytest.mark.parametrize("raw_second", [True, False])
def test_partial_or_bitmap_budget_per_range(tmp_path, raw_second):
    from test_row_id_rewrite import append, ints

    # The raw-only range has a larger bitmap than the indexed range's
    # budget, so it must be excluded even with per-range accounting.
    shards = [(1, [9, 15, 30]), (4, [5, 25, 45])]
    table = _bitmap_range_table(tmp_path, [(1, [9, 15, 9])] if raw_second else shards)
    if raw_second:
        append(table, id=ints(4, 5, 6),
               embedding=pa.array([[0, 1], [1, 0], [0.2, 0.8]], pa.list_(pa.float32())),
               pt=ints(0, 0, 0), price=ints(5, 25, 45),
               tags=pa.array([None, [7], [2]], pa.list_(pa.int32())))
        table.new_global_index_build_builder().with_index_column("price").with_index_type("bitmap").execute()
    predicate = {"method": "or", "children": [
        {"method": "between", "field": "price", "literals": [10, 20]},
        {"method": "isNull", "field": "embedding"},
    ]}
    for mode in ("fast", "full", "detail"):
        selected = table.copy({"vector-index.search-mode": mode})
        search = _single(selected).with_query_vector([0, 1]).with_limit(1).with_filter(predicate)
        assert list(search.execute().row_ids()) == [1]


def test_partial_or_nested_and_inherits_range(tmp_path):
    table = _bitmap_range_table(tmp_path, [(1, [1, 2, 3]), (4, [9, 15, 9]), (7, [35, 40, 45])])
    # Only the middle file fits. An unbounded lookup of either leaf declines.
    sizes = [p.stat().st_size for p in tmp_path.rglob("bitmap-global-index-*.index")]
    table = table.copy({"bitmap-index.fallback-scan-max-size": f"{min(sizes)} b"})
    lower = {"method": "greaterOrEqual", "field": "price", "literals": [10]}
    upper = {"method": "lessOrEqual", "field": "price", "literals": [20]}
    unknown = {"method": "isNull", "field": "embedding"}
    by_id = {"method": "equal", "field": "id", "literals": [5]}
    inner = {"method": "and", "children": [upper, {"method": "or", "children": [by_id, unknown]}]}
    predicate = {"method": "and", "children": [
        lower, {"method": "or", "children": [upper, dict(by_id, literals=[99])]},
        {"method": "or", "children": [inner, unknown]},
    ]}
    search = _single(table).with_query_vector([0, 1]).with_limit(1).with_filter(predicate)
    assert list(search.execute().row_ids()) == [4]


def test_partial_or_maxsim_trims_each_token_before_union(tmp_path):
    from test_row_id_rewrite import append, ints

    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("""CREATE TABLE paimon.default.t (id INT, embeddings FLOAT[][])
        WITH ('bucket'='-1', 'data-evolution.enabled'='true', 'row-tracking.enabled'='true',
        'global-index.enabled'='true', 'vector-index.search-mode'='fast',
        'scalar-index.search-mode'='fast', 'vector-index.post-filter.candidates-factor'='1')""")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("default.t")
    vectors = [[[1, 0], [0.95, 0.2]], [[0, 1]], [[1, 1]]]
    append(table, id=ints(0, 1, 2), embeddings=pa.array(vectors, pa.list_(pa.list_(pa.float32()))))
    (table.new_global_index_build_builder().with_index_column("embeddings").with_index_type("ivf-flat")
     .with_options({"ivf-flat.dimension": "2", "ivf-flat.nlist": "1"}).execute())
    table.new_global_index_build_builder().with_index_column("id").with_index_type("btree").execute()
    for value in (999, 2):
        # Row 2 has the best combined score but loses both token-level top-1 searches.
        predicate = {"method": "or", "children": [
            {"method": "equal", "field": "id", "literals": [value]},
            {"method": "isNotNull", "field": "embeddings"},
        ]}
        search = (table.new_vector_search_builder().with_vector_column("embeddings")
                  .with_multi_vector(vectors=[(1, 0), (0, 1)]).with_limit(1)
                  .with_option("refine_factor", "1").with_filter(predicate))
        assert list(search.execute().row_ids()) == [0]
        plan = search.new_vector_search_scan().scan()
        result, = _read_with_executor(search, plan, False)
        assert list(result.row_ids()) == [0]


def test_centroid_full_text_precedes_top_k(tmp_path):
    import pickle

    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    ctx.sql("CREATE TABLE paimon.db.docs (id INT, embedding FLOAT[], content STRING) "
            "WITH ('bucket'='-1', 'data-evolution.enabled'='true', 'row-tracking.enabled'='true', "
            "'global-index.enabled'='true', 'vector-index.post-filter.candidates-factor'='1')")
    ctx.sql("INSERT INTO paimon.db.docs (id, embedding, content) VALUES (0, [1.0, 0.0], NULL), "
            "(1, [0.0, 1.0], 'lake storage'), (2, [0.0, 0.0], 'cloud')")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.docs")
    build = table.new_global_index_build_builder().with_index_column('embedding').with_index_type('ivf-flat')
    build.with_options({'ivf-flat.dimension': '2', 'ivf-flat.nlist': '1', 'ivf-flat.metric': 'l2',
                        'ivf-flat.sharding': 'centroid', 'ivf-flat.centroid.nlist': '1',
                        'extra_fields': '{"id":"bitmap"}'}).execute()
    assert build.with_options({'extra_fields': '{"content":"full-text"}'}).add_fields() == 1
    search = _single(table).with_limit(1).with_filter({'method': 'or', 'children': [
        {'method': 'matchAll', 'field': 'content', 'literals': ['lake storage', '{}']},
        {'method': 'matchAny', 'field': 'content', 'literals': ['absent']}]})
    plan = pickle.loads(pickle.dumps(search.new_vector_search_scan().scan()))
    result = search.new_vector_search_read().read_plan(plan)
    assert list(result.row_ids()) == [1]
    assert build.drop_fields() == 1


def test_batch_order_empty_results_and_scan_reuse(table):
    queries = [[1, 0], [0, 1], [1, 0]]
    builder = (table.new_batch_vector_search_builder().with_vector_column('embedding')
               .with_query_vectors(queries).with_limit(1))
    plan = builder.new_vector_search_scan().scan()
    results = builder.new_batch_vector_search_read().read_batch_plan(plan)
    assert all(isinstance(r, GlobalIndexResult) for r in results)
    assert [r.row_ids() for r in results] == [
        _single(table).with_query_vector(q).with_limit(1).execute().row_ids() for q in queries]
    assert [r.row_ids() for r in builder.execute()] == [r.row_ids() for r in results]
    builder.with_filter({'method': 'equal', 'field': 'id', 'literals': [99]})
    assert [len(r) for r in builder.execute()] == [0, 0, 0]


@pytest.mark.parametrize('query', [None, []])
def test_invalid_query_is_reported_before_planning(table, query):
    builder = table.new_vector_search_builder().with_vector_column('embedding').with_limit(1)
    if query is not None:
        builder.with_query_vector(query)
    with pytest.raises(Exception, match='vector|Vector'):
        builder.new_vector_search_read()
    with pytest.raises(Exception, match='Query vectors'):
        (table.new_batch_vector_search_builder().with_vector_column('embedding')
         .with_limit(1).with_query_vectors([]).execute())


def test_single_vector_keyword_matches_stub(table):
    builder = _single(table).with_query_vector(vector=[1, 0]).with_limit(1)
    assert builder.execute().row_ids() == _single(table).with_limit(1).execute().row_ids()


def test_multi_vector_query_reranks_complete_embedding_lists(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog('paimon', {'warehouse': str(tmp_path)})
    ctx.sql('CREATE SCHEMA paimon.db')
    ctx.sql("CREATE TABLE paimon.db.chunks (id INT, embeddings FLOAT[][]) "
            "WITH ('bucket'='-1', 'data-evolution.enabled'='true', "
            "'row-tracking.enabled'='true', 'global-index.enabled'='true', "
            "'vector-index.search-mode'='fast')")
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('db.chunks')
    write = table.new_batch_write_builder()
    writer = write.new_write()
    commit = write.new_commit()
    try:
        writer.write_arrow(pa.record_batch([
            pa.array([10, 20, 30], type=pa.int32()),
            pa.array([[[1, 0], [1, 0]], [[0, 1]], [[1, 1]]],
                     type=pa.list_(pa.list_(pa.float32()))),
        ], names=['id', 'embeddings']))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()

    assert (table.new_global_index_build_builder().with_index_column('embeddings')
            .with_index_type('ivf-flat').with_options({
                'ivf-flat.dimension': '2', 'ivf-flat.nlist': '1'}).execute()) == 1
    result = (table.new_vector_search_builder().with_vector_column('embeddings')
              .with_multi_vector(vectors=[(1, 0), (0, 1)]).with_limit(1).execute())
    assert list(result.row_ids().values()) == pytest.approx([2 ** 0.5])
    rows = pa.Table.from_batches(result.new_read_builder().with_projection(['id']).read())
    assert rows.column('id').to_pylist() == [30]


@pytest.mark.parametrize('batch', [False, True])
def test_raw_options_survive_scan_read_and_use_raw_metric_options(table, batch):
    import pickle
    builder = (table.new_batch_vector_search_builder().with_query_vectors([[1, 0], [1, 0]])
               if batch else table.new_vector_search_builder().with_query_vector([1, 0]))
    builder.with_options({'global-index.ivf-flat.index-columns': 'embedding',
                          'fields.embedding.index-options': '{"dimension":2,"nlist":1}',
                          'opaque.future.option': '{"value":[1,2]}'})
    builder.with_vector_column('embedding').with_limit(3)
    plan = pickle.loads(pickle.dumps(builder.new_vector_search_scan().scan()))
    reader = builder.new_batch_vector_search_read() if batch else builder.new_vector_search_read()
    # Mutating the builder must not change captured reader configuration.
    builder.with_options({'global-index.ivf-flat.index-columns': 'other',
                          'global-index.diskann.index-columns': 'embedding', 'metric': 'l2'})
    results = reader.read_batch_plan(plan) if batch else [reader.read_plan(plan)]
    for result in results:
        assert sorted(result.row_ids().values()) == pytest.approx([0, 1, 1])
    results = builder.execute() if batch else [builder.execute()]
    for result in results:
        assert sorted(result.row_ids().values()) == pytest.approx([1 / 3, 1, 1])


def test_options_keep_index_metadata_and_ignore_removed_option_hints(table):
    expected = _single(table).execute().row_ids()
    for key in ('index_type', 'index-type', 'vector.index-type', 'fields.embedding.index-type'):
        assert _single(table.copy({key: 'diskann'})).with_option(key, 'ivf-flat').execute().row_ids() == expected
    (table.new_global_index_build_builder().with_index_column('embedding')
     .with_index_type('ivf-flat').with_options({'dimension': '2', 'nlist': '1', 'metric': 'l2'}).execute())
    expected = _single(table).execute().row_ids()
    assert (_single(table).with_options({'global-index.invalid-unused-type.index-columns': 'embedding'})
            .execute().row_ids()) == expected
    # Table defaults are not explicit query metrics. Both JSON namespaces obey
    # that boundary when the persisted index uses a different metric.
    for key, value in (
        ('ivf-flat.metric', 'cosine'),
        ('fields.embedding.index-options', '{"metric":"cosine"}'),
        ('fields.embedding.pk-vector.index.options', '{"metric":"cosine"}'),
    ):
        assert (_single(table.copy({key: value, 'global-index.diskann.index-columns': 'embedding'}))
                .execute().row_ids()) == expected
        with pytest.raises(Exception, match='does not match index metric'):
            _single(table).with_option(key, value).execute()


def test_hybrid_options_are_captured_with_the_route_builder(table):
    hybrid = table.new_hybrid_search_builder()
    hybrid.add_vector_route('embedding', [1, 0], 3, options={
        'global-index.ivf-flat.index-columns': 'embedding', 'ivf-flat.metric': 'l2'}).with_limit(3)
    captured = hybrid.route_builders()[0].search_builder()
    hybrid.add_vector_route('embedding', [1, 0], 3, options={
        'global-index.diskann.index-columns': 'embedding', 'diskann.metric': 'inner_product'})
    assert sorted(captured.execute().row_ids().values()) == pytest.approx([1 / 3, 1, 1])
    updated = hybrid.route_builders()[1].search_builder()
    assert sorted(updated.execute().row_ids().values()) == pytest.approx([0, 1, 1])


def test_captured_vector_route_removes_option_overrides(table):
    key = "vector-index.search-mode"
    hybrid = table.new_hybrid_search_builder().with_limit(3)
    hybrid.add_vector_route("embedding", [1, 0], 3, options={key: "fast"})
    route, = hybrid.route_builders()
    builder = route.search_builder()
    assert not route.execute().row_ids()
    builder.with_option(key, None)
    assert len(route.execute().row_ids()) == 3
    builder.with_option(key, "fast").with_options({key: None})
    assert len(route.execute().row_ids()) == 3


def test_builders_have_no_separate_type_setter(table):
    for builder in (table.new_vector_search_builder(), table.new_batch_vector_search_builder(),
                    table.new_hybrid_search_builder()):
        assert not hasattr(builder, 'with_vector_index_type')


def test_top_k_retains_ranked_read_context(table):
    found = _single(table).execute()
    best = found.top_k(1)
    assert best.snapshot_id() == found.snapshot_id()
    from pypaimon_rust import GlobalIndexResult
    combined = best.or_(found)
    assert combined.row_ids() == found.row_ids()
    assert combined.score(-1) is None
    assert GlobalIndexResult.union_row_ids([found, best]).snapshot_id() == found.snapshot_id()
    selected = combined.results()
    assert combined.results() is selected
    selected.clear()
    selected |= best.results()
    assert combined.row_ids() == best.row_ids()
    assert combined.snapshot_id() == found.snapshot_id()
    assert pa.Table.from_batches(combined.new_read_builder().with_projection(["id"]).read()).num_rows == 1
    left = GlobalIndexResult.from_scored_row_ids({5: 0.25})
    right = GlobalIndexResult.from_scored_row_ids({5: 0.75, 6: 1.0})
    assert left.or_(right).score(5) == 0.25
    assert left.or_(right).score(6) == 1.0
    assert GlobalIndexResult.union_row_ids([left, found, found]).snapshot_id() is None
    with pytest.raises(ValueError, match="Missing score"):
        left.results().add(6)
        left.row_ids()
    expected = _single(table).with_limit(1).execute()
    first = min(row_id for row_id, score in found.row_ids().items() if score == 1.0)
    assert best.row_ids() == expected.row_ids() == {first: 1.0}
    rows = pa.Table.from_batches(expected.new_read_builder().with_projection(['id']).read())
    _assert_ranked_hits(best, rows.column('id').to_pylist(), [1.0])
    shifted = best.offset(0)
    assert shifted.snapshot_id() == best.snapshot_id()
    _assert_ranked_hits(shifted, rows.column('id').to_pylist(), [1.0])
    assert len(found) == 3
    assert len(found.top_k(0)) == 0
    ties = GlobalIndexResult.from_scored_row_ids({9: 1.0, 2: 1.0, 1: 0.5})
    assert ties.top_k(1).row_ids() == {2: 1.0}
    for result in (GlobalIndexResult.from_row_ranges([]), GlobalIndexResult.from_splits(1, [])):
        with pytest.raises(NotImplementedError, match="Scored global row IDs"):
            result.top_k(1)


def test_edited_and_merged_results_keep_relevance_order(tmp_path):
    table = _create_de_table(tmp_path, "'vector-index.search-mode'='full'")
    _write(table, [1, 2, 3], [[0, 1], [1, 0], [1, 0]], [0, 0, 0])
    hits = _single(table).execute()
    top = hits.top_k(1)
    _assert_ranked_hits(top.or_(hits), [2, 3, 1], [1., 1., 1 / 3])
    rows = hits.results()
    rows -= top.results()
    _assert_ranked_hits(hits, [3, 1], [1., 1 / 3])
    rows |= top.results()
    _assert_ranked_hits(hits, [2, 3, 1], [1., 1., 1 / 3])


def test_matching_snapshot_ids_do_not_prove_a_shared_read_context(table, tmp_path):
    import pickle

    other = _create_de_table(tmp_path / "other", "'vector-index.search-mode'='full'")
    _write(other, [9], [[1, 0]], [0])
    left = _single(table).execute()
    for right in (_single(other).execute(), pickle.loads(pickle.dumps(left))):
        assert left.snapshot_id() == right.snapshot_id() is not None
        merged = left.or_(right)
        assert merged.snapshot_id() is None
        assert GlobalIndexResult.union_row_ids([left, right]).snapshot_id() is None
        with pytest.raises(Exception, match="require a result returned by a table search"):
            merged.new_read_builder().with_projection(["id"]).read()


def test_pickle_search_selections(table):
    import pickle

    found = _single(table).with_limit(2).execute()
    for selection in (found, GlobalIndexResult.from_scored_row_ids({}),
                      GlobalIndexResult.from_row_ranges([(1, 2)])):
        restored = pickle.loads(pickle.dumps(selection))
        assert restored.snapshot_id() == selection.snapshot_id()
        assert len(restored) == len(selection)
        builder = table.new_read_builder().with_projection(['id'])

        def ids(result):
            plan = builder.new_scan().with_global_index_result(result).plan()
            return [row for batch in builder.new_read().read(plan.splits()) for row in batch.to_pylist()]

        assert ids(restored) == ids(selection)
    assert pickle.loads(pickle.dumps(found)).row_ids() == found.row_ids()


def test_external_result_uses_same_scan_type_without_search_context(table):
    found = _single(table).with_limit(1).execute()
    external = GlobalIndexResult.from_scored_row_ids(found.row_ids())
    builder = table.new_read_builder().with_projection(['id'])
    plan = builder.new_scan().with_global_index_result(external).plan()
    expected = pa.Table.from_batches(found.new_read_builder().with_projection(['id']).read())
    actual = pa.Table.from_batches(builder.new_read().read(plan.splits()))
    assert actual.column('id').to_pylist() == expected.column('id').to_pylist()
    assert external.row_ids() == found.row_ids()
    with pytest.raises(Exception, match='require a result returned by a table search'):
        external.new_read_builder().read()
    with pytest.raises(TypeError):
        builder.new_scan().with_global_index_result(found.row_ids())

def _partial_range_query(tmp_path, index_type, shards, raw=None, delete_last=False):
    scalar_mode = 'full' if raw else 'fast'
    table = _create_de_table(tmp_path, f"""'scalar-index.search-mode'='{scalar_mode}',
        'vector-index.search-mode'='fast', 'ivf-flat.metric'='l2',
        'deletion-vectors.enabled'='{str(delete_last).lower()}',
        'vector-index.post-filter.candidates-factor'='1'""")
    for ids in shards:
        vectors = [[0, 1]] * (len(ids) - 1) + [[1, 0]]
        if len(ids) == 3:
            vectors = [[0.2, 0.8], [1, 0], [0.3, 0.7]]
        _write(table, ids, vectors, [0] * len(ids))
        table.new_global_index_build_builder().with_index_column('id').with_index_type(index_type).execute()
    if raw:
        _write(table, raw, [[0, 1], [1, 0], [0.5, 0.5]], [0] * len(raw))
    (table.new_global_index_build_builder().with_index_column('embedding')
     .with_index_type('ivf-flat').with_options({'dimension': '2', 'nlist': '1'}).execute())
    sizes = [p.stat().st_size for p in tmp_path.rglob(f'{index_type}-global-index-*.index')]
    assert len(sizes) == len(shards)
    budget = max(sizes) + 1
    if delete_last:
        b = table.new_batch_write_builder()
        b.new_commit().commit(b.new_update().delete_by_predicate(
            {'field': 'id', 'method': 'in', 'literals': shards[-1]}))
        budget = min(sizes) + 1
        assert budget < max(sizes)
    return table.copy({f'{index_type}-index.fallback-scan-max-size': f'{budget} b',
                       'global-index.filter.refine-from-data': 'false'})


@pytest.mark.parametrize('middle', [15, 21])
def test_bitmap_budget_preserves_unindexed_scalar_rows(tmp_path, middle):
    table = _partial_range_query(tmp_path, 'bitmap', [[9, middle, 30], [5, 25, 45]], raw=[12, 33, 55])
    leaf = {'field': 'id', 'method': 'between', 'literals': [10, 20]}
    for predicate in [leaf, {'method': 'or', 'children': [
            leaf, {'field': 'id', 'method': 'equal', 'literals': [999]}]}]:
        search = _single(table).with_query_vector([0, 1]).with_limit(1).with_filter(predicate)
        assert list(search.execute().row_ids()) == [6]


@pytest.mark.parametrize('deleted', [True, False])
def test_partial_or_only_budgets_live_ranges(tmp_path, deleted):
    if deleted:
        table = _partial_range_query(tmp_path, 'bitmap', [[9] * 8 + [15], [5, 25, 45, 46, 47, 48, 49, 50, 51]],
                                     delete_last=True)
    else:
        table = _partial_range_query(tmp_path, 'btree', [[9, 15, 30], [5, 25, 45]])
    predicate = {'method': 'or', 'children': [
        {'field': 'id', 'method': 'between', 'literals': [10, 20]},
        {'field': 'embedding', 'method': 'isNull'},
    ]}
    search = _single(table).with_query_vector([0, 1]).with_limit(1).with_filter(predicate)
    assert list(search.execute().row_ids()) == ([8] if deleted else [1])


def test_partial_or_does_not_fetch_confirmed_blob(tmp_path):
    from test_blob_uri_reader import descriptor
    from test_row_id_rewrite import append, blobs, ints, make_table

    catalog = PaimonCatalog({'warehouse': str(tmp_path)})
    catalog.create_database('d')
    table = make_table(catalog, {'id': 'INT', 'embedding': dict(type='ARRAY', element='FLOAT'), 'payload': 'BLOB'},
                       {'global-index.enabled': 'true', 'ivf-flat.metric': 'l2', 'scalar-index.search-mode': 'fast',
                        'vector-index.search-mode': 'fast', 'vector-index.post-filter.candidates-factor': '1',
                        'blob-descriptor-field': 'payload'})
    append(table, id=ints(9, 8, 7), embedding=pa.array([[0, 1], [1, 0], [0.2, 0.8]], pa.list_(pa.float32())),
           payload=blobs(*([descriptor(0, 4)] * 3)))
    table.new_global_index_build_builder().with_index_column('id').with_index_type('bitmap').execute()
    (table.new_global_index_build_builder().with_index_column('embedding')
     .with_index_type('ivf-flat').with_options({'dimension': '2', 'nlist': '1'}).execute())
    predicate = {'method': 'or', 'children': [
        {'field': 'id', 'method': 'equal', 'literals': [9]}, {'field': 'payload', 'method': 'isNull'}]}
    search = _single(table).with_query_vector([0, 1]).with_limit(1).with_filter(predicate)
    assert list(search.execute().row_ids()) == [0]
    batch = (table.new_batch_vector_search_builder().with_vector_column('embedding')
             .with_query_vectors([[0, 1], [0, 1]]).with_limit(1).with_filter(predicate))
    plan = batch.new_vector_search_scan().scan()
    for results in [batch.execute(), _read_with_executor(batch, plan, True)]:
        assert [list(result.row_ids()) for result in results] == [[0], [0]]


def test_partial_or_centroid_deduplicates_before_limit(tmp_path):
    table = _create_de_table(tmp_path, "'ivf-flat.metric'='l2', 'scalar-index.search-mode'='fast', "
                             "'vector-index.post-filter.candidates-factor'='1'")
    _write(table, [10, 20, 30, 40], [[0, 1], [0.1, 0.9], [0.9, 0.1], [1, 0]], [0] * 4)
    (table.new_global_index_build_builder().with_index_column('embedding').with_index_type('ivf-flat')
     .with_options({'ivf-flat.dimension': '2', 'ivf-flat.nlist': '1', 'ivf-flat.sharding': 'centroid',
                    'ivf-flat.centroid.nlist': '2', 'ivf-flat.metric': 'l2'}).execute())
    table.new_global_index_build_builder().with_index_column('id').with_index_type('bitmap').execute()
    predicate = {'method': 'or', 'children': [
        {'field': 'id', 'method': 'in', 'literals': [10, 30]},
        {'field': 'embedding', 'method': 'isNull'},
    ]}
    # The unfiltered search returns rows 0 and 1, and the exact search
    # returns rows 0 and 2. Row 0 must only consume one slot.
    search = (_single(table).with_query_vector([0, 1]).with_limit(2)
              .with_option('centroid.nprobe', '2').with_filter(predicate))
    result = search.execute()
    assert sorted(result.row_ids()) == [0, 2]
    rows = pa.Table.from_batches(result.new_read_builder().with_projection(['id']).read())
    assert rows.column('id').to_pylist() == [10, 30]


def test_unscored_selection_from_portable_bitmap():
    # pyroaring.BitMap64([0, 2, 3, 2**32 - 1, 2**32, 2**32 + 1]).serialize()
    bitmap = bytes.fromhex(
        "0200000000000000000000003a3000000200000000000200ffff0000180000001e000000000002000300ffff"
        "010000003a30000001000000000001001000000000000100")
    assert len(GlobalIndexResult.from_bitmap(bitmap)) == 6
    assert len(GlobalIndexResult.from_bitmap(bytes(8))) == 0
    with pytest.raises(ValueError, match="Trailing bytes"):
        GlobalIndexResult.from_bitmap(bitmap + b"extra")
    with pytest.raises(ValueError):
        GlobalIndexResult.from_bitmap(bitmap[:-1])
    with pytest.raises(ValueError, match="exceeds i64"):
        GlobalIndexResult.from_bitmap(bytes.fromhex("0100000000000000000000803a3000000100000000000000100000000000"))


def test_raw_split_preserves_scalar_only_work_when_redistributed(table):
    import json
    import pickle
    from pypaimon_rust import RawVectorSearchSplit

    snapshot = table.latest_snapshot()
    first = RawVectorSearchSplit([(2, 3), (0, 1)], scalar_only_ranges=[(0, 3), (6, 7)])
    second = RawVectorSearchSplit([(2, 5)])

    class Sources(list):
        def __iter__(self):
            assert not getattr(self, "visited", False)
            self.visited = True
            return super().__iter__()

    plan = VectorScanPlan(Sources([second, first]), snapshot)
    assert plan.scalar_prefilter_ranges() == [(0, 1)]
    assert not hasattr(plan, "raw_split_prefilters")
    copied = pickle.loads(pickle.dumps(plan))
    scoring, filtering = copied.splits()
    assert scoring.scalar_only_ranges() == []
    assert filtering.scalar_only_ranges() == [(0, 3)]
    alone = VectorScanPlan([pickle.loads(pickle.dumps(filtering))], snapshot)
    assert alone.scalar_prefilter_ranges() == [(0, 3)]
    legacy = VectorScanPlan([second, first], snapshot, scalar_prefilter_ranges=[(1, 2)])
    assert [s.scalar_only_ranges() for s in legacy.splits()] == [[(2, 2)], [(1, 2)]]
    assert VectorScanPlan(legacy.splits(), snapshot).scalar_prefilter_ranges() == [(1, 2)]
    with pytest.raises(ValueError, match="nonnegative"):
        RawVectorSearchSplit([(0, 2)], scalar_only_ranges=[(-1, 0)])
    state = json.loads(first._serialize())
    state["scalar_only"][0]["from"] = -1
    with pytest.raises(ValueError, match="nonnegative"):
        RawVectorSearchSplit._deserialize(json.dumps(state).encode())


def test_offset_keeps_scored_ids_and_rejects_invalid_domains():
    hits = GlobalIndexResult.from_scored_row_ids({1: 0.5, 3: 0.75})
    assert hits.offset(100).top_k(1).row_ids() == {103: 0.75}
    assert hits.row_ids() == {1: 0.5, 3: 0.75}
    assert hits.offset((1 << 63) - 4).row_ids()[(1 << 63) - 1] == 0.75
    assert hits.offset(-1).row_ids() == {0: 0.5, 2: 0.75}
    for offset in [-2, -(1 << 63), (1 << 63) - 3]:
        with pytest.raises(ValueError, match="int64"):
            hits.offset(offset)
    for result in (GlobalIndexResult.from_row_ranges([(0, 1)]), GlobalIndexResult.from_splits(1, [])):
        with pytest.raises(NotImplementedError, match="Scored global row IDs"):
            result.offset(1)


def test_negative_score_ids_and_signed_bitmap_bounds():
    hits = GlobalIndexResult.from_scored_row_ids({0: 0.25, 1: 1.0})
    restore, (state, *_) = hits.__reduce__()
    assert restore(state).row_ids() == hits.row_ids()
    shifted = hits.top_k(1).offset(-1)
    assert shifted.score(0) == 1.0
    assert shifted.score(-1) is None
    shifted.results().add(1 << 63)
    with pytest.raises(ValueError, match="exceeds i64"):
        shifted.row_ids()


def test_selection_uses_only_current_ids_for_offsets():
    import pickle
    hits = GlobalIndexResult.from_scored_row_ids({1: 1.0, 3: 0.75, (1 << 63) - 1: 0.25})
    best = hits.top_k(1).offset(3)
    assert list(best.results()) == [4]
    restored = pickle.loads(pickle.dumps(best.offset(-2)))
    restored.results().add(4)
    assert restored.row_ids() == {2: 1.0, 4: 0.75}
    assert restored.score(4) == 0.75
    from pypaimon_rust import HybridSearchWeightedResult
    restored.results().clear()
    restored.results().add(2)
    restored.results().add(7)
    filled = HybridSearchWeightedResult(restored).result()
    assert filled.row_ids() == {2: 1.0, 7: 0.0}
    assert pickle.loads(pickle.dumps(filled.offset(-1))).score(6) == 0.0


def test_shared_bitmap_edits_reach_all_scored_consumers():
    import pickle
    from pypaimon_rust import RoaringBitmap64

    hits = GlobalIndexResult.from_scored_row_ids({2: 1.0, 3: 0.5, 4: 0.75})
    rows = hits.results()
    assert 2 in rows and -1 not in rows and "2" not in rows and (1 << 64) not in rows
    rows -= RoaringBitmap64([2])
    assert hits.top_k(1).row_ids() == {4: 0.75}
    assert len(GlobalIndexResult.union_row_ids([hits])) == 2
    assert hits.or_(GlobalIndexResult.from_scored_row_ids({2: 0.25})).score(2) == 0.25
    (positions, scores), = GlobalIndexResult.select_rows([hits], pa.array([2, 4, 3]))
    assert positions.to_pylist() == [1, 2] and scores.to_pylist() == [0.75, 0.5]
    restored, alias = pickle.loads(pickle.dumps((hits, rows)))
    assert restored.results() is alias
    assert restored.row_ids() == {3: 0.5, 4: 0.75}
    alias.clear()
    alias.add_range(2, 4)
    assert alias.max() == 3 and alias.rank(2) == 1
    assert restored.scored_rows()[0].to_pylist() == [2, 3]
    assert restored.score(4) == 0.75
    assert list(rows) == [3, 4]
    rows -= rows
    assert len(hits) == 0


def test_shared_result_selection_and_explicit_prefilter_ranges():
    hits = [GlobalIndexResult.from_scored_row_ids({7: 0.5, 1: 0.75, 4: 1.0}),
            GlobalIndexResult.from_scored_row_ids({1: 0.5, 4: 1.0})]
    assert len(GlobalIndexResult.union_row_ids(hits)) == 3
    assert hits[0].scored_rows()[0].to_pylist() == [1, 4, 7]
    ids, scores = hits[0].scored_rows(sort_by_score=True)
    assert ids.to_pylist() == [4, 1, 7] and scores.to_pylist() == [1, 0.75, 0.5]
    assert GlobalIndexResult.from_splits(3, []).data_splits() == []
    rows = pa.array([7, 1, 3, 4])
    selections = GlobalIndexResult.select_rows(hits, rows, limit=2, sort_by_score=True)
    assert [(pos.to_pylist(), scores.to_pylist()) for pos, scores in selections] == [
        ([1, 0], [0.75, 0.5]), ([3, 1], [1.0, 0.5])]
    plan = VectorScanPlan([], scalar_prefilter_ranges=[(1, 3), (4, 5)])
    assert plan.scalar_prefilter_ranges() == [(1, 5)]
    with pytest.raises(ValueError, match="ordered"):
        VectorScanPlan([], scalar_prefilter_ranges=[(2, 1)])


def test_read_plans_defers_shared_file_io_and_honors_zero_limit(tmp_path):
    import shutil

    fixture = Path(__file__).resolve().parents[3] / "crates/paimon/testdata/pkvector/pk_vector_ivf_flat"
    table = Table.from_path(shutil.copytree(fixture, tmp_path / "t").as_uri())
    result, = (table.new_batch_vector_search_builder().with_query_vectors([[0, 0]])
               .with_vector_column("embedding").with_limit(3).execute())
    builder = table.new_read_builder().with_projection(["id"])
    plan = builder.new_scan().with_global_index_result(result).plan()
    assert len(plan) > 0
    for file in (tmp_path / "t" / "bucket-0").glob("*.parquet"):
        file.unlink()

    # The scan is non-empty; the quota belongs to the reader.
    zero = builder.with_limit(0).new_read()
    assert [list(reader) for reader in zero.read_plans([plan, plan])] == [[], []]
    read = builder.with_limit(1).new_read()
    for plans in ([plan], [plan, plan]):
        readers = read.read_plans(plans)
        for reader in readers:
            with pytest.raises(ValueError, match="NotFound"):
                list(reader)


def test_read_plans_parallelism(pk_table):
    builder = pk_table.new_read_builder().with_projection(["id"])
    plan = builder.new_scan().plan()
    read = builder.new_read()
    with pytest.raises(ValueError, match="parallelism"):
        read.read_plans([plan], parallelism=0)
    expected = [row for batch in read.read(plan, ordered=True) for row in batch.to_pylist()]
    for reader in read.read_plans([plan, plan], parallelism=2):
        assert [row for batch in reader for row in batch.to_pylist()] == expected


@pytest.mark.parametrize('limit', [None, 1])
@pytest.mark.parametrize('batch_size', [1, 1024])
def test_read_overlapping_primary_key_results(pk_table, limit, batch_size):
    pk_table = pk_table.copy({"read.batch-size": str(batch_size)})
    builder = pk_table.new_read_builder().with_projection(['id', 'embedding'])
    if limit:
        builder.with_limit(limit)
    first, second = (pk_table.new_batch_vector_search_builder().with_query_vectors([[0, 0], [4, 0]])
                     .with_vector_column('embedding').with_limit(3).execute())
    empty = GlobalIndexResult.from_splits(first.snapshot_id(), [])
    results = [first, second, empty, first]
    plans = [builder.new_scan().with_global_index_result(result).plan() for result in results]
    read = builder.new_read()
    expected = [[row for batch in read.read(plan) for row in batch.to_pylist()] for plan in plans]
    readers = read.read_plans(plans, parallelism=2)
    assert [reader.schema.names for reader in readers] == [['id', 'embedding']] * 4
    batches = [list(reader) for reader in readers]
    assert [[row for batch in query for row in batch.to_pylist()] for query in batches] == expected
    if batch_size == 1024:
        # A small union fits one batch. Two independent scans would allocate different buffers.
        assert batches[0][0].column(0).buffers()[1].address == batches[3][0].column(0).buffers()[1].address
    assert read.read_plans([]) == []


def test_pickle_hybrid_route_preserves_live_builder(table):
    import pickle
    hybrid = table.new_hybrid_search_builder().add_vector_route("embedding", [1, 0], 3).with_limit(3)
    route, = hybrid.route_builders()
    route.search_builder().with_limit(1)
    restored, search = pickle.loads(pickle.dumps((route, route.search_builder())))
    assert restored.search_builder() is search
    assert restored.snapshot().id == route.snapshot().id
    assert restored.execute().row_ids() == route.execute().row_ids()
    search.with_limit(2)
    result = restored.execute()
    assert len(result.row_ids()) == 2
    scored = pickle.loads(pickle.dumps(hybrid.to_route_result(restored, result)))
    assert scored.result().row_ids() == result.row_ids()
    from pypaimon_rust import HybridSearchRanker
    assert HybridSearchRanker.RRF.rank([scored], 3).row_ids() == hybrid.rank([scored]).row_ids()
