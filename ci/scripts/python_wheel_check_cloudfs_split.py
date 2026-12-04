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

# Check S3, GCS and Azure against the pyarrow-cloudfs split.
#
# Usage: python_wheel_check_cloudfs_split.py missing|mismatch|installed
#
# missing: run with pyarrow installed but not pyarrow-cloudfs. Each enabled
#   filesystem must fail with a message pointing at pyarrow-cloudfs, both
#   from pyarrow.fs and from FileSystem.from_uri.
# mismatch: run with pyarrow installed but not pyarrow-cloudfs. Installs an
#   empty pyarrow-cloudfs of another version, as 'pip install -U pyarrow'
#   leaves behind after upgrading from a placeholder release, checks that each
#   enabled filesystem fails with the command to install the matching
#   version, then uninstalls it again.
# installed: run with both installed. FileSystem.from_uri must resolve each
#   enabled filesystem even if pyarrow.fs was never imported.
#
# A filesystem is checked when its PYARROW_TEST_<NAME> variable is ON.

import base64
import hashlib
import os
import subprocess
import sys
import tempfile
import zipfile

from pyarrow.lib import ArrowInvalid

# (PYARROW_TEST_ variable, pyarrow.fs name, URI, FileSystem.type_name)
FILESYSTEMS = [
    ("PYARROW_TEST_S3", "S3FileSystem",
     "s3://bucket/key?region=us-east-1", "s3"),
    ("PYARROW_TEST_GCS", "GcsFileSystem",
     "gs://anonymous@bucket/key", "gcs"),
    ("PYARROW_TEST_AZURE", "AzureFileSystem",
     "abfs://container@account.dfs.core.windows.net/key"
     "?credential_kind=anonymous", "abfs"),
]

MISMATCHED_VERSION = "0.0.1"


def write_empty_cloudfs_wheel(directory, version):
    """Write an empty pyarrow-cloudfs wheel, without needing a build backend."""
    dist_info = f"pyarrow_cloudfs-{version}.dist-info"
    files = {
        "pyarrow_cloudfs/__init__.py": b"",
        f"{dist_info}/METADATA": (
            "Metadata-Version: 2.1\n"
            "Name: pyarrow-cloudfs\n"
            f"Version: {version}\n"
        ).encode(),
        f"{dist_info}/WHEEL": (
            "Wheel-Version: 1.0\n"
            "Generator: arrow-ci\n"
            "Root-Is-Purelib: true\n"
            "Tag: py3-none-any\n"
        ).encode(),
    }
    record = []
    for path, content in files.items():
        digest = base64.urlsafe_b64encode(
            hashlib.sha256(content).digest()).rstrip(b"=").decode()
        record.append(f"{path},sha256={digest},{len(content)}")
    record.append(f"{dist_info}/RECORD,,")
    files[f"{dist_info}/RECORD"] = ("\n".join(record) + "\n").encode()

    wheel_path = os.path.join(
        directory, f"pyarrow_cloudfs-{version}-py3-none-any.whl")
    with zipfile.ZipFile(wheel_path, "w") as wheel:
        for path, content in files.items():
            wheel.writestr(path, content)
    return wheel_path


mode = sys.argv[1]
enabled = [fs for fs in FILESYSTEMS if os.environ.get(fs[0]) == "ON"]

if mode == "mismatch":
    pip = [sys.executable, "-m", "pip"]
    with tempfile.TemporaryDirectory() as directory:
        wheel_path = write_empty_cloudfs_wheel(directory, MISMATCHED_VERSION)
        subprocess.run(pip + ["install", "--no-deps", wheel_path], check=True)
    try:
        # A fresh interpreter, so pyarrow.fs runs its check at import time.
        subprocess.run([sys.executable, __file__, "mismatch-check"], check=True)
    finally:
        subprocess.run(pip + ["uninstall", "--yes", "pyarrow-cloudfs"],
                       check=True)
    print(f"Checked mismatch: {[name for _, name, _, _ in enabled]}")
    sys.exit(0)

if mode == "mismatch-check":
    import pyarrow
    expected = f"pyarrow-cloudfs=={pyarrow.__version__}"

for _, name, uri, type_name in enabled:
    if mode == "mismatch-check":
        from pyarrow._fs import FileSystem
        try:
            FileSystem.from_uri(uri)
        except ArrowInvalid as e:
            assert expected in str(e), e
        else:
            raise AssertionError(f"from_uri resolved {uri} with a mismatched "
                                 "pyarrow-cloudfs")

        import pyarrow.fs as fs
        try:
            getattr(fs, name)
        except ImportError as e:
            assert expected in str(e), e
        else:
            raise AssertionError(f"{name} available with a mismatched "
                                 "pyarrow-cloudfs")
    elif mode == "missing":
        try:
            from pyarrow._fs import FileSystem
            FileSystem.from_uri(uri)
        except ArrowInvalid as e:
            assert "pyarrow-cloudfs" in str(e), e
        else:
            raise AssertionError(f"from_uri resolved {uri} without pyarrow-cloudfs")

        import pyarrow.fs as fs
        try:
            getattr(fs, name)
        except ImportError as e:
            assert "pyarrow-cloudfs" in str(e), e
        else:
            raise AssertionError(f"{name} available without pyarrow-cloudfs")
    elif mode == "installed":
        from pyarrow._fs import FileSystem
        filesystem, _ = FileSystem.from_uri(uri)
        assert filesystem.type_name == type_name, filesystem.type_name
    else:
        raise ValueError(f"unknown mode: {mode}")

if mode == "mismatch-check":
    # The extensions must not have been imported: their RPATH would let the
    # loader pick up the mismatched libraries.
    for module in ("pyarrow._s3fs", "pyarrow._gcsfs", "pyarrow._azurefs"):
        assert module not in sys.modules, module

print(f"Checked {mode}: {[name for _, name, _, _ in enabled]}")
