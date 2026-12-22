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

import pyarrow as pa
import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "update_stub_docstrings.py"
_strip_signature = runpy.run_path(str(SCRIPT))["_strip_signature"]


def test_cython_constructor_signature() -> None:
    # Sphinx reads the constructor signature from the runtime docstring.
    doc = pa.BufferReader.__doc__
    assert doc is not None and doc.startswith("BufferReader(")
    assert _strip_signature(pa.BufferReader, doc) == doc.split("\n\n", 1)[1]


@pytest.mark.parametrize("obj", [pa.NA, pa.cpp_build_info])
def test_instance_with_class_docstring(obj: object) -> None:
    assert obj.__doc__ == type(obj).__doc__
    assert _strip_signature(obj, obj.__doc__) is None


def test_property_signature() -> None:
    info = pytest.importorskip("pyarrow._dataset_parquet").RowGroupInfo
    assert _strip_signature(info.num_rows, "RowGroupInfo.num_rows(self)") is None


@pytest.mark.parametrize(
    "doc, expected",
    [
        ("type: object", None),
        ("type: pyarrow._csv.ReadOptions", None),
        ("type: 'int64_t'", None),
        ("type: the array's data type", "type: the array's data type"),
    ],
)
def test_attribute_declaration(doc: str, expected: str | None) -> None:
    assert _strip_signature(pa.Array.type, doc) == expected


@pytest.mark.parametrize(
    "doc, expected",
    [
        ("None", None),
        ("__float__: object", "__float__: object"),
        ("float(self)", None),
        ("FloatScalar.__float__(self)\n\nReturn a float.", "Return a float."),
        ("float(self) returns a float.", "float(self) returns a float."),
        ("other(self)\n\nDetails.", "other(self)\n\nDetails."),
    ],
)
def test_strip_signature(doc: str, expected: str | None) -> None:
    assert _strip_signature(pa.FloatScalar.__float__, doc) == expected
