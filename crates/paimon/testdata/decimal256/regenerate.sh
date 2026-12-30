#!/usr/bin/env bash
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

set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "usage: $0 <paimon-java-checkout> <empty-output-directory>" >&2
  exit 2
fi

readonly COMMIT="1f7d7f48da25c078f8c7d1d7506aabe50b0d2eaf"
readonly SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
readonly GENERATOR="JavaDecimalFixtureGeneratorTest"
mkdir -p "$2"
readonly OUTPUT="$(cd "$2" && pwd)"
if [[ -n "$(find "$OUTPUT" -mindepth 1 -print -quit)" ]]; then
  echo "output directory must be empty: $OUTPUT" >&2
  exit 1
fi

# Build a clean copy so the caller's working tree is untouched and the
# snapshots record the Java commit in writerVersion.
BUILD="$(mktemp -d)"
trap 'rm -rf "$BUILD"' EXIT
git clone --quiet --local --no-checkout "$1" "$BUILD"
git -C "$BUILD" checkout --quiet --detach "$COMMIT"
target="$BUILD/paimon-core/src/test/java/org/apache/paimon/fixture"
mkdir -p "$target"
cp "$SCRIPT_DIR/java/$GENERATOR.java" "$target/"

mvn -f "$BUILD/pom.xml" -pl paimon-codegen-loader -am -Pfast-build \
  -DskipTests package
mvn -f "$BUILD/pom.xml" -pl paimon-core -am -Pfast-build \
  -DfailIfNoTests=false -DwildcardSuites=none -Dtest="$GENERATOR" \
  -Dgenerate.decimal.fixture.output="$OUTPUT" test

# Keep the Zstd stream and the uncompressed ROW index independently readable.
cp -R "$OUTPUT/default.db" "$BUILD/default.db"
python3 - "$BUILD"/default.db/decimal_row/bucket-0/*.row <<'PY'
from pathlib import Path
import sys

row = Path(sys.argv[1])
data = row.read_bytes()
# The 32-byte ROW footer stores the index offset at byte 12.
offset = int.from_bytes(data[-20:-12], "little")
row.with_suffix(".zst").write_bytes(data[:offset])
row.with_suffix(".index").write_bytes(data[offset:])
row.unlink()
PY
COPYFILE_DISABLE=1 tar -czf "$OUTPUT/decimal256-java.tar.gz" -C "$BUILD" default.db
echo "Generated fixtures under $OUTPUT"
