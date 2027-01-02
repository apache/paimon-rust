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

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.python_release_version import ROOT, build_version, project_config
from scripts.verify_python_wheels import VerificationError, parse_metadata, verify_sdk


class PyPaimonReleaseTest(unittest.TestCase):
    def test_rc_and_final_versions_come_from_the_workspace_tag(self):
        with patch("scripts.python_release_version.workspace_version", return_value="2.2.0"):
            self.assertEqual("2.2.0rc2", build_version(ROOT, "v2.2.0-rc2"))
            self.assertEqual("2.2.0", build_version(ROOT, "v2.2.0"))
            with self.assertRaisesRegex(ValueError, "does not match"):
                build_version(ROOT, "v2.3.0")
        with patch("scripts.python_release_version.workspace_version", return_value="0.7.0"):
            with self.assertRaisesRegex(ValueError, "start at 2.2.0"):
                build_version(ROOT, "v0.7.0")

    def test_packages_have_one_name_and_disjoint_python_versions(self):
        config = project_config(ROOT, "2.2.0rc1", legacy=False)
        native = config["project"]
        legacy = project_config(ROOT, "2.2.0rc1", legacy=True)["project"]
        self.assertEqual("pypaimon", native["name"])
        self.assertEqual("2.2.0rc1", native["version"])
        self.assertEqual(">=3.10,<4", native["requires-python"])
        self.assertEqual(">=3.6,<3.10", legacy["requires-python"])
        for key in ("name", "scripts", "dependencies", "optional-dependencies"):
            self.assertEqual(native[key], legacy[key])
        self.assertEqual("pypaimon.cli:main", native["scripts"]["paimon"])
        self.assertEqual(["pypaimon", "pypaimon_rust"], config["tool"]["maturin"]["python-packages"])
        self.assertNotIn("Private :: Do Not Upload", native["classifiers"])

    def test_verifier_rejects_split_distribution_and_wrong_python_range(self):
        headers = (
            b"Metadata-Version: 2.4\nName: pypaimon\nVersion: 2.2.0\n"
            b"Requires-Python: >=3.10,<4\nRequires-Dist: pyarrow\n"
            b"License-Expression: Apache-2.0\nLicense-File: LICENSE\n"
            b"License-File: NOTICE\nLicense-File: THIRD-PARTY-LICENSES.html\n"
        )
        parse_metadata(headers, "wheel")
        for invalid in (
            headers.replace(b"Name: pypaimon", b"Name: pypaimon-rust"),
            headers + b"Requires-Dist: pypaimon_rust>=0.7\n",
            headers.replace(b">=3.10,<4", b">=3.6"),
        ):
            with self.assertRaises(VerificationError):
                parse_metadata(invalid, "wheel")

    def test_verifier_requires_complete_sdk_and_matching_provenance(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            package = root / "paimon-python/pypaimon"
            package.mkdir(parents=True)
            (package / "__init__.py").touch()
            files = ["python/pypaimon/__init__.py"]
            provenance = b"python-2.2.0-" + b"a" * 40
            with patch("scripts.verify_python_wheels.ROOT", root):
                verify_sdk(files, "python/", "2.2.0", provenance)
                with self.assertRaisesRegex(VerificationError, "missing PyPaimon modules"):
                    verify_sdk([], "python/", "2.2.0", provenance)
                with self.assertRaisesRegex(VerificationError, "provenance"):
                    verify_sdk(files, "python/", "2.2.1", provenance)


if __name__ == "__main__":
    unittest.main()
