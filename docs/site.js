/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements. See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership. The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

const {execFileSync} = require('node:child_process');
const fs = require('node:fs');
const path = require('node:path');

const [command, ...args] = process.argv.slice(2);
const site = process.env.PAIMON_DIR
  ? path.resolve(process.env.PAIMON_DIR)
  : path.join(__dirname, '.paimon');
const prepare = command === 'start' || command === 'build';

// Use the main site's configuration and lockfile, including when previewing a Rust PR.
if (prepare && !process.env.PAIMON_DIR) {
  fs.mkdirSync(site, {recursive: true});
  const git = (...args) => execFileSync('git', args, {cwd: site, encoding: 'utf8'});
  if (!fs.existsSync(path.join(site, '.git'))) {
    git('init', '--quiet');
    git('remote', 'add', 'origin', 'https://github.com/apache/paimon.git');
    git('sparse-checkout', 'set', '--no-cone', '/docs/');
  }
  const fetch = ref => git('fetch', '--quiet', '--depth=1', '--no-tags', '--filter=blob:none', 'origin', ref);
  fetch('master');
  // Bootstrap against the paired importer until apache/paimon#12608 lands.
  if (git('ls-tree', '--name-only', 'FETCH_HEAD', 'docs/docs/pypaimon')) {
    fetch('6b7f22b8f0b71dc4ca96d47b71daf985748c8d49');
  }
  git('checkout', '--quiet', '--detach', 'FETCH_HEAD');
}

const yarn = (...args) => execFileSync(process.execPath, [process.env.npm_execpath, ...args], {
  cwd: path.join(site, 'docs'),
  env: {...process.env, PAIMON_RUST_DIR: path.resolve(__dirname, '..')},
  stdio: 'inherit',
});
if (prepare) yarn('install', '--frozen-lockfile');
const build = path.join(__dirname, 'build');
if (command === 'build') args.unshift('--out-dir', build);
if (command === 'serve') args.unshift('--dir', build);
yarn(command, ...args);
