<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# PyPaimon

PyPaimon is the Python API for Apache Paimon. It lets you manage catalogs,
read and write tables with Arrow or pandas, and work with text, vectors,
images and video.

## Installation

Starting with 2.2, install one distribution for the Python SDK and the native
runtime. Python 3.10+ wheels include both `pypaimon` and `pypaimon_rust`.
Python 3.6–3.9 use the pure Python wheel.

```sh
python -m pip install "pypaimon>=2.2"
paimon --help
```

When upgrading an environment that has `pypaimon-rust`, uninstall that old
distribution **before** installing the new PyPaimon wheel. Otherwise both
distributions own the same native module. If you removed it after upgrading,
reinstall PyPaimon with `--force-reinstall`. Remove `pypaimon-rust` from
your requirements and keep existing `import pypaimon_rust` statements.

## Development

Use a clean virtual environment with Python 3.11+ and a Rust toolchain. From
the root of [apache/paimon-rust](https://github.com/apache/paimon-rust), install
the local native binding and editable SDK for development.

```sh
python -m pip install --upgrade pip maturin
maturin develop --locked -m bindings/python/Cargo.toml
python -m pip install -e ./paimon-python --group ./paimon-python/pyproject.toml:dev
python -m pytest paimon-python/pypaimon/tests/build_info_test.py
```

The binding-only development project is private. To test the combined package,
use another clean environment and a fresh output directory.

```sh
python -m pip install tomli-w
python scripts/python_release_version.py --output target/pypaimon
python -m pip install ./target/pypaimon/bindings/python
python -c 'import pypaimon, pypaimon_rust'
```

For the Java interoperability tests, check out `apache/paimon` separately
at the revision in `.github/workflows/ci-python.yml`. Place a copy of this
`paimon-python` directory at its root in place of any older SDK. Run the
workflow's Java build there, followed by
`bash paimon-python/dev/lint-python.sh -i mixed`.

## Documentation

Edit the [PyPaimon guides](../docs/pypaimon/pages) alongside SDK changes.
See [the preview instructions](../docs/README.md#preview-and-build) to build the shared site locally.

- [PyPaimon overview](https://paimon.apache.org/docs/master/pypaimon/)
- [Installation](https://paimon.apache.org/docs/master/pypaimon/installation/) and [quick start](https://paimon.apache.org/docs/master/pypaimon/quick-start/)
- [Python API](https://paimon.apache.org/docs/master/pypaimon/python-api/)
- [Multimodal API](https://paimon.apache.org/docs/master/pypaimon/multimodal-api/)
