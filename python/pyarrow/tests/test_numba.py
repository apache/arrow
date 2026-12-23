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

"""Reading Arrow arrays: element types, nulls, producers, layouts."""

from decimal import Decimal

import pytest

import pyarrow as pa

nb = pytest.importorskip("numba")

from numba.core.errors import TypingError  # noqa: E402

from pyarrow.numba import _register  # noqa: E402  (registers the extension)

_register()


def test_array_attributes():
    view = pa.array([1, None, 3, None]).slice(1)

    @nb.njit
    def attributes(a):
        return a.length, a.null_count, a.offset

    assert attributes(view) == (3, 2, 1)


@pytest.mark.parametrize("array", [
    pa.array([[1], None, [2, 3], None], pa.list_(pa.int64())),
    pa.array(["a", None, "b", "a"]).dictionary_encode(),
    pa.array([{"x": 1}, None, {"x": 2}, None]),
    pa.nulls(4),
    pa.array([Decimal(1), None, Decimal(2), None], pa.decimal256(40, 2)),
], ids=["list", "dictionary", "struct", "null", "decimal256"])
def test_any_array_type_reads_its_metadata(array):
    """Typing accepts any array; a null array reports every element null."""
    view = array.slice(1)

    @nb.njit
    def metadata(a):
        return len(a), a.length, a.null_count, a.offset, a.type

    assert metadata(view) == (3, 3, view.null_count, 1, view.type)


def test_datatype_arguments_compare_at_compile_time():
    @nb.njit
    def compare(a, b):
        return a == b, a != b, a

    assert compare(pa.int64(), pa.int64()) == (True, False, pa.int64())
    assert compare(pa.timestamp("ms"), pa.timestamp("ms", "UTC")) == (
        False, True, pa.timestamp("ms"))


@pytest.mark.parametrize("pa_type", [
    pa.int8(), pa.int16(), pa.int32(), pa.int64(),
    pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64(),
    pa.float32(), pa.float64(), pa.bool_(),
], ids=str)
def test_scalar_arguments_arrive_as_values(pa_type):
    @nb.njit
    def ident(s):
        return s

    value = True if pa_type == pa.bool_() else 1
    expected = pa.scalar(value, pa_type).as_py()
    assert ident(pa.scalar(value, pa_type)) == expected
    assert ident(pa.scalar(None, pa_type)) is None


def test_scalar_argument_is_refined_by_none_check():
    @nb.njit
    def increment(s):
        return s + 1 if s is not None else -1

    assert increment(pa.scalar(41)) == 42


@pytest.mark.parametrize("scalar", [pa.scalar([1]), pa.scalar("a")],
                         ids=["list", "string"])
def test_unsupported_scalar_types_raise_at_typing(scalar):
    @nb.njit
    def ident(s):
        return s

    with pytest.raises((TypeError, TypingError),
                       match="Unsupported PyArrow type"):
        ident(scalar)


def test_returning_a_borrowed_array_is_refused():
    @nb.njit
    def ident(a):
        return a

    with pytest.raises(NotImplementedError,
                       match="cannot return an Arrow array argument"):
        ident(pa.array([1, 2]))
