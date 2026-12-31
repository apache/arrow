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

"""Direct tests for the pure helpers behind the extension."""

import pathlib
import re

import pytest

import pyarrow as pa

pytest.importorskip("numba")

from pyarrow.numba import _register  # noqa: E402
from pyarrow.numba._utils import (  # noqa: E402
    _arrow_type_to_nb_type,
    _is_var_width,
)

_register()


@pytest.mark.parametrize("arrow_type,expected", [
    (pa.string(), True),
    (pa.large_string(), True),
    (pa.binary(), True),
    (pa.large_binary(), True),
    (pa.binary(8), True),
    (pa.int64(), False),
    (pa.date32(), False),
    (pa.bool_(), False),
])
def test_is_var_width(arrow_type, expected):
    assert _is_var_width(arrow_type) is expected


@pytest.mark.parametrize("arrow_type,bitwidth,signed", [
    (pa.int8(), 8, True),
    (pa.int64(), 64, True),
    (pa.uint16(), 16, False),
    (pa.uint64(), 64, False),
])
def test_integer_type_mapping(arrow_type, bitwidth, signed):
    mapped = _arrow_type_to_nb_type(arrow_type)
    assert mapped.bitwidth == bitwidth
    assert mapped.signed is signed


@pytest.mark.parametrize("arrow_type,expected", [
    (pa.float32(), "float32"),
    (pa.float64(), "float64"),
    (pa.bool_(), "bool"),
])
def test_scalar_type_mapping(arrow_type, expected):
    assert str(_arrow_type_to_nb_type(arrow_type)) == expected


def test_unsupported_type_mapping_raises():
    with pytest.raises(TypeError, match="Unsupported PyArrow type"):
        _arrow_type_to_nb_type(pa.decimal256(40, 2))
    with pytest.raises(TypeError, match="Unsupported PyArrow type"):
        _arrow_type_to_nb_type(pa.list_(pa.int64()))


@pytest.mark.skipif(not pathlib.Path("/proc/self/maps").exists(),
                    reason="needs /proc/self/maps")
def test_libarrow_python_is_loaded_once():
    """Symbols resolve through pyarrow.lib: one copy of the extension library."""
    paths = set()
    for line in pathlib.Path("/proc/self/maps").read_text().splitlines():
        columns = line.split()
        if len(columns) >= 6:
            mapped = columns[-1]
            if re.fullmatch(r"libarrow_python\.so(\.[\w.]+)?",
                            pathlib.Path(mapped).name):
                paths.add(mapped)
    assert len(paths) == 1, paths
