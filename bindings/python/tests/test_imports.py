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

"""Public module names for the native SDK and the DataFusion integration."""

import pickle

import pypaimon_rust
from pypaimon_rust import RawFullTextSearchSplit, datafusion


def test_native_classes_have_one_identity_across_import_paths():
    for name in (
        "PaimonCatalog", "CatalogError", "Table", "TableSchema", "ReadBuilder",
        "Split", "BatchWriteBuilder", "MergeBatchExecution", "MergePlan", "MergeProjection", "VectorSearchBuilder",
        "GlobalIndexBuildBuilder", "Snapshot",
    ):
        cls = getattr(pypaimon_rust, name)
        assert cls.__module__ == "pypaimon_rust"
        assert getattr(datafusion, name) is cls


def test_sql_api_belongs_to_datafusion():
    assert datafusion.__name__ == "pypaimon_rust.datafusion"
    for name in ("SQLContext", "SQLOptions", "PythonScalarUDF", "udf"):
        assert getattr(datafusion, name).__module__ == datafusion.__name__
        assert not hasattr(pypaimon_rust, name)


def test_split_pickle_resolves_both_module_names():
    split = RawFullTextSearchSplit([(1, 4)])
    # Protocol 2 stores the module as a newline-terminated GLOBAL operand.
    current = pickle.dumps(split, protocol=2)
    assert b"cpypaimon_rust\nRawFullTextSearchSplit\n" in current
    legacy = current.replace(b"cpypaimon_rust\n", b"cpypaimon_rust.datafusion\n")
    for payload in (current, legacy):
        restored = pickle.loads(payload)
        assert type(restored) is RawFullTextSearchSplit
        assert restored.row_ranges() == [(1, 4)]
