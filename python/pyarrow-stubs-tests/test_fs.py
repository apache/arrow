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

from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow.fs as fs

from _check import assert_type, check


def test_local_filesystem(tmp_path: Path) -> None:
    local = fs.LocalFileSystem()
    check(assert_type(local, fs.LocalFileSystem), fs.LocalFileSystem)
    check(assert_type(local.type_name, str), str)

    info = local.get_file_info(str(tmp_path))
    check(assert_type(info, fs.FileInfo), fs.FileInfo)
    check(assert_type(info.type, fs.FileType), fs.FileType)
    check(assert_type(info.path, str), str)

    selector = fs.FileSelector(str(tmp_path), recursive=True)
    infos = local.get_file_info(selector)
    check(assert_type(infos, list[fs.FileInfo]), list)

    sub = fs.SubTreeFileSystem(str(tmp_path), local)
    check(assert_type(sub, fs.SubTreeFileSystem), fs.SubTreeFileSystem)

    resolved_fs, resolved_path = fs.FileSystem.from_uri(tmp_path.as_uri())
    check(assert_type(resolved_fs, fs.FileSystem), fs.FileSystem)
    check(assert_type(resolved_path, str), str)


def test_invalid_usage() -> None:
    if TYPE_CHECKING:
        fs.FileSelector(123)  # type: ignore[arg-type]
