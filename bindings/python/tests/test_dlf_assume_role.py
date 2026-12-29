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
import os
import pickle
import subprocess
import sys

import pytest

from pypaimon_rust import PaimonCatalog, Table, supports_dlf_assume_role


def options():
    return {
        "metastore": "rest", "warehouse": "warehouse",
        "uri": "https://cn-hangzhou-vpc.dlf.aliyuncs.com",
        "token.provider": "dlf", "dlf.token-loader": "assume_role",
        "dlf.role-arn": "acs:ram::1234567890123456:role/test-reader",
        "data-token.enabled": "true",
    }


def make_table(tmp_path, settings):
    response = json.dumps({
        "database": "db", "name": "t", "path": str(tmp_path), "schemaId": 3, "isExternal": False,
        "schema": {"fields": [], "options": {"type": "object-table", "path": "unused"},
                   "partitionKeys": [], "primaryKeys": []},
    })
    return Table.from_rest_response(
        response, database="db", table="t", rest_options=settings, initial_data_token=({}, 2**63 - 1),
    )


def test_inline_credentials_stay_local(tmp_path, monkeypatch):
    assert supports_dlf_assume_role()
    monkeypatch.setenv("ALIBABA_CLOUD_ACCESS_KEY_ID", "caller-id")
    monkeypatch.setenv("ALIBABA_CLOUD_ACCESS_KEY_SECRET", "caller-secret")
    settings = {
        **options(),
        "dlf.access-key-id": os.environ["ALIBABA_CLOUD_ACCESS_KEY_ID"],
        "dlf.access-key-secret": os.environ["ALIBABA_CLOUD_ACCESS_KEY_SECRET"],
    }
    table = make_table(tmp_path, settings)
    assert table.location() == str(tmp_path)
    for operation in [lambda: pickle.dumps(table), lambda: PaimonCatalog._from_options(settings)]:
        with pytest.raises(ValueError, match="local only") as exc:
            operation()
        assert "caller-secret" not in str(exc.value)
        assert "caller-id" not in str(exc.value)


@pytest.mark.parametrize("provided,missing", [
    ("dlf.access-key-id", "dlf.access-key-secret"),
    ("dlf.access-key-secret", "dlf.access-key-id"),
])
def test_incomplete_accesskeys_cannot_fall_back_or_be_restored(provided, missing):
    settings = {**options(), provided: "secret-sentinel"}
    with pytest.raises(ValueError, match=missing) as exc:
        PaimonCatalog(settings)
    assert "secret-sentinel" not in str(exc.value)
    with pytest.raises(ValueError, match="local only") as exc:
        PaimonCatalog._from_options(settings)
    assert "secret-sentinel" not in str(exc.value)


def test_ecs_worker_ignores_ambient_keys(tmp_path, monkeypatch):
    monkeypatch.setenv("ALIBABA_CLOUD_ACCESS_KEY_ID", "caller-id")
    monkeypatch.setenv("ALIBABA_CLOUD_ACCESS_KEY_SECRET", "caller-secret")
    monkeypatch.setenv("DLF_TOKEN_PATH", "not-a-real-token-file")
    settings = options()
    catalog = PaimonCatalog._from_options(settings)
    table = make_table(tmp_path, settings)
    payload = pickle.dumps((catalog, table))
    assert b"caller-secret" not in payload and b"caller-id" not in payload
    assert not {"dlf.access-key-id", "dlf.access-key-secret"}.intersection(catalog.rest_options())
    child = """
import pickle, sys
catalog, table = pickle.loads(sys.stdin.buffer.read())
assert catalog.rest_options()['dlf.token-loader'] == 'assume_role'
assert not {'dlf.access-key-id', 'dlf.access-key-secret'}.intersection(catalog.rest_options())
assert table.location() == sys.argv[1]
"""
    env = os.environ.copy()
    env.pop("ALIBABA_CLOUD_ACCESS_KEY_ID")
    env.pop("ALIBABA_CLOUD_ACCESS_KEY_SECRET")
    subprocess.run([sys.executable, "-c", child, str(tmp_path)], env=env, input=payload,
                   check=True, timeout=30)


@pytest.mark.parametrize("origin", ["path", "schema", "restore"])
def test_path_table_inline_credentials_stay_local(tmp_path, origin):
    settings = {**options(), "dlf.access-key-id": "caller-id", "dlf.access-key-secret": "caller-secret"}
    schema = make_table(tmp_path, options()).schema_json()
    location = str(tmp_path)
    if origin == "restore":
        # A payload written by an older client must also be checked.
        clean = Table.from_resolved_schema(location, schema, options=options())
        assert pickle.loads(pickle.dumps(clean)).location() == location
        state = json.loads(clean.__reduce__()[1][0])
        state[0]["Filesystem"]["options"] = settings
        with pytest.raises(ValueError, match="local only") as exc:
            Table._restore(json.dumps(state).encode(), None)
    else:
        if origin == "path":
            (tmp_path / "schema").mkdir()
            (tmp_path / "schema" / "schema-3").write_text(schema)
            table = Table.from_path(location, options=settings)
        else:
            table = Table.from_resolved_schema(location, schema, options=settings)
        with pytest.raises(ValueError, match="local only") as exc:
            pickle.dumps(table)
    assert "caller-secret" not in str(exc.value)
    assert "caller-id" not in str(exc.value)
