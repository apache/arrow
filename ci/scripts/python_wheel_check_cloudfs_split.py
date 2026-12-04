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
# Usage: python_wheel_check_cloudfs_split.py missing|installed
#
# missing: run with pyarrow installed but not pyarrow-cloudfs. Each enabled
#   filesystem must fail with a message pointing at pyarrow-cloudfs, both
#   from pyarrow.fs and from FileSystem.from_uri.
# installed: run with both installed. FileSystem.from_uri must resolve each
#   enabled filesystem even if pyarrow.fs was never imported.
#
# A filesystem is checked when its PYARROW_TEST_<NAME> variable is ON.

import os
import sys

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

mode = sys.argv[1]
enabled = [fs for fs in FILESYSTEMS if os.environ.get(fs[0]) == "ON"]

for _, name, uri, type_name in enabled:
    if mode == "missing":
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

print(f"Checked {mode}: {[name for _, name, _, _ in enabled]}")
