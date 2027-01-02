#!/usr/bin/env python3

# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Stage PyPaimon release builds without changing the developer checkout."""

from __future__ import annotations

import argparse
import re
import runpy
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path


TAG_PATTERN = re.compile(r"^v(?P<base>\d+\.\d+\.\d+)(?:-rc(?P<rc>[1-9]\d*))?$")
ROOT = Path(__file__).resolve().parents[1]


def workspace_version(root: Path) -> str:
    with (root / "Cargo.toml").open("rb") as source:
        return str(tomllib.load(source)["workspace"]["package"]["version"])


def python_version(tag: str, expected_base: str) -> str:
    match = TAG_PATTERN.fullmatch(tag)
    if match is None:
        raise ValueError(f"invalid release tag: {tag}")
    base = match.group("base")
    if base != expected_base:
        raise ValueError(f"tag {base} does not match workspace {expected_base}")
    rc = match.group("rc")
    return base if rc is None else f"{base}rc{rc}"


def build_version(root: Path, tag: str | None) -> str:
    if not tag:
        # Local builds track the SDK's development version, even before the
        # Rust workspace adopts the matching release version.
        info = runpy.run_path(str(root / "paimon-python/pypaimon/build_info.py"))
        version = info["package_version"]()
        if not version:
            raise ValueError("cannot determine PyPaimon development version")
        return version
    base = workspace_version(root)
    version = python_version(tag, base)
    if tuple(map(int, base.split("."))) < (2, 2, 0):
        raise ValueError("unified PyPaimon releases start at 2.2.0")
    return version


def project_config(root: Path, version: str, *, legacy: bool) -> dict:
    """Share the SDK's dependency specifiers, extras, entry points and README."""
    with (root / "paimon-python/pyproject.toml").open("rb") as source:
        sdk = tomllib.load(source)
    project = sdk["project"]
    if legacy:
        project["classifiers"] = [
            value for value in project["classifiers"]
            if not re.search(r"Python :: 3\.\d{2}$", value)
        ]
        project["requires-python"] = ">=3.6,<3.10"
        return sdk

    with (root / "bindings/python/pyproject.toml").open("rb") as source:
        config = tomllib.load(source)
    native = config["project"]
    del project["dynamic"]
    project["version"] = version
    for key in ("requires-python", "license", "license-files"):
        project[key] = native[key]
    project["classifiers"] = [
        value for value in project["classifiers"]
        if not re.search(r"Python :: 3\.[6-9]$", value)
    ] + ["Programming Language :: Rust"]
    config["project"] = project
    del config["dependency-groups"]
    maturin = config["tool"]["maturin"]
    maturin["python-packages"] = ["pypaimon", "pypaimon_rust"]
    maturin["include"].append({
        "path": "python/pypaimon/_full_version", "format": ["sdist", "wheel"]
    })
    return config


def stage(root: Path, output: Path, version: str, commit: str, *, legacy: bool) -> None:
    import tomli_w

    # A fresh build directory prevents stale modules and host-specific libraries
    # from leaking into a later build. Only stage the SDK's installable files.
    output.mkdir(parents=True, exist_ok=False)
    sdk = root / "paimon-python"
    if legacy:
        project = output
        packages = project
        for file in ("setup.py", "LICENSE", "NOTICE", "MANIFEST.in"):
            shutil.copy2(sdk / file, project / file)
    else:
        # Keep the relative Cargo workspace layout for maturin's source archive.
        for file in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml"):
            shutil.copy2(root / file, output / file)
        for directory in (".cargo", "crates", "benchmarks/tpcds", "bindings/c", "bindings/python"):
            shutil.copytree(
                root / directory, output / directory,
                ignore=shutil.ignore_patterns(".venv", "__pycache__", ".pytest_cache",
                                             "dist", "target", "*.so", "*.pyd", "uv.lock", "licenses"),
            )
        project = output / "bindings/python"
        packages = project / "python"
    shutil.copy2(sdk / "README.md", project / "README.md")
    for file in (sdk / "pypaimon").rglob("*.py"):
        relative = file.relative_to(sdk)
        if relative.parts[1] == "tests":
            continue
        destination = packages / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(file, destination)
    (packages / "pypaimon/_full_version").write_text(
        f"python-{version}-{commit}\n", encoding="utf-8", newline="\n"
    )
    config = project_config(root, version, legacy=legacy)
    (project / "pyproject.toml").write_bytes(tomli_w.dumps(config).encode())


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tag", help="Use the SDK development version if omitted")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--legacy", action="store_true")
    args = parser.parse_args()
    try:
        version = build_version(ROOT, args.tag)
        if args.output:
            commit = subprocess.check_output(
                ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
            ).strip() if (ROOT / ".git").exists() else "UNKNOWN"
            stage(ROOT, args.output, version, commit, legacy=args.legacy)
    except (KeyError, OSError, ValueError, tomllib.TOMLDecodeError) as error:
        print(f"Python release preparation failed: {error}", file=sys.stderr)
        return 1
    print(version)
    return 0


if __name__ == "__main__":
    sys.exit(main())
