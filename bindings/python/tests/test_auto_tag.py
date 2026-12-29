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
import pytest

from pypaimon_rust import PaimonCatalog


@pytest.mark.parametrize("kind", ["pk", "evolution", "append"])
def test_auto_tag_diff_uses_preceding_period(tmp_path, kind):
    primary = kind == "pk"
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.create_database("db")
    options = {"bucket": "1"} if primary else {"data-evolution.enabled": "true", "row-tracking.enabled": "true"}
    if kind == "append":
        options = {"bucket": "-1"}
    schema = dict(fields=[dict(id=0, name="id", type="INT NOT NULL"), dict(id=1, name="v", type="STRING")],
                  primaryKeys=["id"] if primary else [], partitionKeys=[], options=options)
    catalog.create_table("db.t", json.dumps(schema))
    table = catalog.get_table("db.t")
    for key, value in [(1, "initial"), (1 if primary else 2, "changed"), (3, "latest")]:
        builder = table.new_batch_write_builder()
        writer, commit = builder.new_write(), builder.new_commit()
        try:
            writer.write_arrow(pa.record_batch({"id": pa.array([key], pa.int32()), "v": [value]}))
            commit.commit(writer.prepare_commit())
        finally:
            writer.close()
            commit.close()
    table.create_tag("2026-02-01", 1)
    table.create_tag("other", 3)
    table.create_tag("2026-02-04", 2)

    table.create_tag("2026-02-05", 1)
    # Both endpoints can outlive the snapshot files.
    for snapshot in [1, 2]:
        (tmp_path / "db.db" / "t" / "snapshot" / f"snapshot-{snapshot}").unlink()

    def scan(tag):
        return table.copy({"incremental-to-auto-tag": tag}).new_read_builder()

    for missing in ["2026-02-01", "2026-02-02"]:
        assert not scan(missing).new_scan().plan().splits()
    plan = scan("2026-02-04").new_scan().plan()
    assert plan.snapshot_id() == 2
    splits = pickle.loads(pickle.dumps(plan.splits()))
    rows = scan("2026-02-04").new_read().read(splits)
    assert pa.Table.from_batches(rows)["v"].to_pylist() == ["changed"]

    reverse = scan("2026-02-05")
    if kind == "evolution":
        with pytest.raises(ValueError, match="row ID reassignment"):
            reverse.new_scan().plan()
        return
    splits = pickle.loads(pickle.dumps(reverse.new_scan().plan().splits()))
    if primary:
        assert pa.Table.from_batches(reverse.new_read().read(splits))["v"].to_pylist() == ["initial"]
    else:
        assert not splits
