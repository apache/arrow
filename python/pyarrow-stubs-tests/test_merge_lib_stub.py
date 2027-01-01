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
import runpy

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"


def test_merge_lib_stub(tmp_path: Path) -> None:
    merge = runpy.run_path(str(SCRIPTS / "merge_lib_stub.py"))["merge_lib_stub"]
    sections = tmp_path / "__lib"
    sections.mkdir()
    (sections / "__init__.pyi").write_text("# Stub-only package\n")
    array = ("from pyarrow._compute import CastOptions\n\n"
             "class Array:\n"
             "    type: DataType  # type: ignore[assignment]\n")
    (sections / "array.pyi").write_text(
        "from pyarrow.lib import (\n    DataType,\n)\n"
        + array + '\n__all__ = ["Array"]\n'
    )
    (tmp_path / "lib.pyi").write_text(
        "from pyarrow.__lib.array import *\nclass DataType: ...\n"
    )
    assert merge(tmp_path) == array + "\nclass DataType: ...\n"
