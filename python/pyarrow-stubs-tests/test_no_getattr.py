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
# mypy: warn-unused-ignores

import ast
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.lib as pa_lib


def test_no_module_getattr_in_stubs() -> None:
    stubs_dir = Path(__file__).resolve().parents[1] / "pyarrow-stubs"
    offenders: list[str] = []
    for stub_file in sorted(stubs_dir.rglob("*.pyi")):
        tree = ast.parse(stub_file.read_text(encoding="utf-8"))
        for node in tree.body:
            if isinstance(node, ast.FunctionDef) and node.name == "__getattr__":
                offenders.append(stub_file.relative_to(stubs_dir).as_posix())
    assert not offenders, f"Stub files defining module-level __getattr__: {offenders}"


def test_unknown_module_attributes_rejected() -> None:
    if TYPE_CHECKING:
        pa.nonexistent_attribute  # type: ignore[attr-defined]  # ty: ignore[missing-attribute]  # noqa: E501
        pa_lib.nonexistent_attribute  # type: ignore[attr-defined]  # ty: ignore[missing-attribute]  # noqa: E501
