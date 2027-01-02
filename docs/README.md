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

The [Rust](https://paimon.apache.org/docs/master/rust/) and
[PyPaimon](https://paimon.apache.org/docs/master/pypaimon/) guides use the
same Docusaurus site, navigation and search as the main Paimon documentation.

## Preview and build

From this directory, use Node.js 20 or later, Yarn Classic and Git.

```bash
yarn start
yarn build
yarn serve
```

Open http://localhost:3000/docs/master/rust/ or
http://localhost:3000/docs/master/pypaimon/ after starting the development
server. Run `yarn sync` in a second terminal here to refresh the imported
files after editing. The production build writes the full site to `build/`.
The documentation workflow runs `yarn build` for changes under `docs/`.

The first build checks out the documentation directory from
[apache/paimon](https://github.com/apache/paimon) under `.paimon/` and
installs dependencies from its lockfile. Later builds refresh that checkout.
To use a local copy instead, set `PAIMON_DIR` to its repository root before
running the commands above.

```bash
export PAIMON_DIR=/path/to/paimon
```

## Rust

Edit Markdown or MDX in [rust/pages](rust/pages) and add new pages to
[rust/sidebar.json](rust/sidebar.json) with IDs such as `rust/architecture`.
Keep the [TPC-DS report](rust/pages/benchmark.md) with the Rust guides.
Use Docusaurus front matter, relative page links and `:::note` or
`:::warning` blocks.

## PyPaimon

Edit Markdown or MDX in [pypaimon/pages](pypaimon/pages) and add new pages to
[pypaimon/sidebar.json](pypaimon/sidebar.json) with IDs such as `pypaimon/reading`.
Put diagrams in [static/img/pypaimon](static/img/pypaimon) and refer to them
from a page with `../../static/img/pypaimon/example.svg`.

## Publishing

The main site imports both sections from this repository. Master tracks
`main` and release builds use a pinned revision. The website still invokes
`mkdocs build` to populate the old `/docs/rust/` paths. The template in
[legacy](legacy) redirects those paths to the corresponding versioned guides.
