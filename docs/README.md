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

# Documentation

The [main Paimon documentation site](https://paimon.apache.org/docs/master/)
publishes the PyPaimon and Rust guides from this repository.

## PyPaimon

Edit Markdown and MDX in [pypaimon/pages](pypaimon/pages). Add new pages to
[pypaimon/sidebar.json](pypaimon/sidebar.json) with IDs such as `pypaimon/reading`.
Put diagrams in [static/img/pypaimon](static/img/pypaimon) and refer to them
from a page with `../../static/img/pypaimon/example.svg`. The site keeps the
existing [PyPaimon URLs](https://paimon.apache.org/docs/master/pypaimon/).

To preview both sections, check out [apache/paimon](https://github.com/apache/paimon)
next to this repository. With Node.js 20 and Yarn installed, run the following
from the root of this repository.

```bash
export PAIMON_RUST_DIR="$PWD"
cd ../paimon/docs
yarn install --frozen-lockfile
yarn start
```

Visit http://localhost:3000/docs/master/pypaimon/. Run `yarn sync:rust` in a
second terminal with the same environment and working directory after editing
the source files. Use `yarn build` for a production build. The documentation
workflow runs that build for changes to these guides.

## Standalone Rust site

The standalone site builds [src](src) with [MkDocs](https://www.mkdocs.org/)
and the [Material for MkDocs](https://squidfunk.github.io/mkdocs-material/) theme.

### Prerequisites

- Python 3.8+
- pip3

### Setup

```bash
pip3 install mkdocs-material
```

### Development

Preview the docs locally with live reload:

```bash
cd docs
mkdocs serve
```

Then open [http://127.0.0.1:8000](http://127.0.0.1:8000) in your browser.

### Build

Generate the static site:

```bash
cd docs
mkdocs build
```

The output will be in the `docs/site/` directory.

## Performance Report

The TPC-DS SF100 performance report is maintained as
`docs/src/benchmark.md` and is included in the MkDocs navigation. Preview it
as part of the documentation site:

```bash
cd docs
mkdocs serve
```

Then open <http://127.0.0.1:8000/benchmark/>.
