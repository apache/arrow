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

import math

import pytest

import pyarrow as pa
import pyarrow.testing as pat


@pytest.mark.parametrize("dtype", [
    pa.null(),
    pa.bool_(),
    pa.int8(),
    pa.int16(),
    pa.int32(),
    pa.int64(),
    pa.uint8(),
    pa.uint16(),
    pa.uint32(),
    pa.uint64(),
    pa.float16(),
    pa.float32(),
    pa.float64(),
    pa.decimal32(5, 2),
    pa.decimal64(10, 2),
    pa.decimal128(19, 4),
    pa.decimal256(38, 4),
    pa.string(),
    pa.binary(),
    pa.large_string(),
    pa.large_binary(),
    pa.string_view(),
    pa.binary_view(),
    pa.binary(8),
    pa.date32(),
    pa.date64(),
    pa.time32("s"),
    pa.time32("ms"),
    pa.time64("us"),
    pa.time64("ns"),
    pa.timestamp("us"),
    pa.duration("ms"),
    pa.month_day_nano_interval(),
    pa.list_(pa.int32()),
    pa.large_list(pa.utf8()),
    pa.list_view(pa.int32()),
    pa.large_list_view(pa.utf8()),
    pa.list_(pa.int16(), 3),
    pa.struct([pa.field("a", pa.int32()), pa.field("b", pa.utf8())]),
    pa.map_(pa.utf8(), pa.int64()),
    pa.dictionary(pa.int16(), pa.utf8()),
    pa.union([pa.field("a", pa.int32()), pa.field("b", pa.utf8())], mode="sparse"),
    pa.union([pa.field("a", pa.int32()), pa.field("b", pa.utf8())], mode="dense"),
    pa.run_end_encoded(pa.int32(), pa.int16()),
])
def test_generate_array_types(dtype):
    arr = pat.RandomArrayGenerator(seed=42).array_of(
        dtype, 25, null_probability=0.2)
    arr.validate(full=True)
    assert arr.type == dtype
    assert len(arr) == 25

    empty = pat.RandomArrayGenerator(seed=42).array_of(dtype, 0)
    empty.validate(full=True)
    assert empty.type == dtype
    assert len(empty) == 0


def test_determinism_and_seeds():
    a1 = pat.RandomArrayGenerator(seed=123).array_of(pa.int64(), 100)
    a2 = pat.RandomArrayGenerator(seed=123).array_of(pa.int64(), 100)
    b = pat.RandomArrayGenerator(seed=456).array_of(pa.int64(), 100)
    assert a1.equals(a2)
    assert not a1.equals(b)

    # Sequential calls from the same generator advance its state
    rng = pat.RandomArrayGenerator(seed=7)
    x1 = rng.array_of(pa.int32(), 50)
    x2 = rng.array_of(pa.int32(), 50)
    assert not x1.equals(x2)

    # __new__ without __init__ still initializes the C++ generator via __cinit__
    direct = pat.RandomArrayGenerator.__new__(pat.RandomArrayGenerator)
    assert len(direct.array_of(pa.int32(), 5)) == 5


def test_null_probability():
    no_nulls = pat.RandomArrayGenerator(seed=1).array_of(
        pa.int32(), 100, null_probability=0.0)
    assert no_nulls.null_count == 0

    all_nulls = pat.RandomArrayGenerator(seed=1).array_of(
        pa.int32(), 100, null_probability=1.0)
    assert all_nulls.null_count == 100

    half_nulls = pat.RandomArrayGenerator(seed=1).array_of(
        pa.int32(), 500, null_probability=0.5)
    assert 0 < half_nulls.null_count < 500


def test_field_metadata_options():
    int_field = pa.field(
        "ints", pa.int32(), nullable=False,
        metadata={"min": "10", "max": "20"}
    )
    int_arr = pat.RandomArrayGenerator(seed=9).array_of(int_field, 200)
    int_arr.validate(full=True)
    assert int_arr.null_count == 0
    for val in int_arr.to_pylist():
        assert 10 <= val <= 20

    bool_field = pa.field(
        "bools", pa.bool_(), nullable=False,
        metadata={"true_probability": "1.0"}
    )
    bool_arr = pat.RandomArrayGenerator(seed=9).array_of(bool_field, 50)
    assert bool_arr.to_pylist() == [True] * 50

    float_field = pa.field(
        "floats", pa.float64(), nullable=False,
        metadata={"min": "-1.0", "max": "1.0", "nan_probability": "0.5"}
    )
    float_arr = pat.RandomArrayGenerator(seed=9).array_of(float_field, 200)
    float_arr.validate(full=True)
    vals = float_arr.to_pylist()
    assert any(math.isnan(v) for v in vals)
    assert any(not math.isnan(v) and -1.0 <= v <= 1.0 for v in vals)

    str_field = pa.field(
        "strs", pa.utf8(), nullable=False,
        metadata={"min_length": "4", "max_length": "4", "unique": "3"}
    )
    str_arr = pat.RandomArrayGenerator(seed=9).array_of(str_field, 50)
    str_arr.validate(full=True)
    py_strs = str_arr.to_pylist()
    assert all(len(s) == 4 for s in py_strs)
    assert len(set(py_strs)) <= 3


def test_generate_batch_and_table():
    schema = pa.schema([
        pa.field("i", pa.int32(), nullable=False),
        pa.field("s", pa.utf8()),
        pa.field("f", pa.float64()),
    ], metadata={"origin": "test"})

    batch = pat.RandomArrayGenerator(seed=11).batch_of(schema, 50)
    batch.validate(full=True)
    assert batch.schema.equals(schema, check_metadata=True)
    assert batch.num_rows == 50

    table = pat.RandomArrayGenerator(seed=11).table_of(schema, 50)
    table.validate(full=True)
    assert table.schema.equals(schema, check_metadata=True)
    assert table.num_rows == 50
    assert table.to_batches()[0].equals(batch)

    # Also accept an iterable of Fields
    fields = [pa.field("a", pa.int8()), pa.field("b", pa.bool_())]
    table2 = pat.RandomArrayGenerator(seed=11).table_of(fields, 0)
    table2.validate(full=True)
    assert table2.num_rows == 0
    assert table2.schema == pa.schema(fields)


def test_memory_pool():
    pool = pa.proxy_memory_pool(pa.default_memory_pool())
    arr = pat.RandomArrayGenerator(seed=1).array_of(
        pa.int64(), 1000, memory_pool=pool)
    assert len(arr) == 1000
    assert pool.bytes_allocated() > 0
    del arr
    assert pool.bytes_allocated() == 0


def test_invalid_inputs():
    rng = pat.RandomArrayGenerator(seed=0)

    with pytest.raises(TypeError):
        pat.RandomArrayGenerator(seed=True)
    with pytest.raises(TypeError):
        pat.RandomArrayGenerator(seed="0")
    with pytest.raises(OverflowError):
        pat.RandomArrayGenerator(seed=2**31)

    with pytest.raises(ValueError):
        rng.array_of(pa.int32(), -1)

    with pytest.raises(ValueError):
        rng.array_of(pa.int32(), 10, null_probability=-0.1)

    with pytest.raises(ValueError):
        rng.array_of(pa.int32(), 10, null_probability=1.5)

    with pytest.raises(ValueError):
        rng.array_of(pa.int32(), 10, null_probability=float("nan"))

    with pytest.raises(TypeError):
        rng.array_of(pa.int32(), 10, null_probability=True)

    with pytest.raises(ValueError, match="null_probability cannot be passed"):
        rng.array_of(pa.field("x", pa.int32()), 10, null_probability=0.5)

    with pytest.raises(TypeError):
        rng.batch_of([pa.int32()], 10)

    with pytest.raises(ValueError):
        rng.batch_of([pa.field("x", pa.int32())], -1)


@pytest.mark.nonumpy
def test_works_without_numpy():
    table = pat.RandomArrayGenerator(seed=42).table_of(
        [
            pa.field("i", pa.int64(), nullable=False),
            pa.field("s", pa.utf8()),
            pa.field("b", pa.bool_()),
        ],
        20,
    )
    table.validate(full=True)
    assert table.num_rows == 20
