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

"""One loop per primitive: where the per-element time actually goes."""

from __future__ import annotations

import functools
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, ClassVar

import numpy as np
from numpy.typing import NDArray

import pyarrow as pa
import pyarrow.compute as pc
from benchmarks.numba_common import (
    N,
    Unavailable,
    batch,
    chunked_ints,
    chunked_strings,
    dense_ints,
    dense_values,
    null_mask,
    nullable_ints,
    numba_module,
    require,
    strings,
)

if TYPE_CHECKING:
    from polars import Series

    from pyarrow.tests.numba_util import ArrayProducer, StreamProducer

READ_OPS = (
    "getitem_optional",
    "getitem_dense",
    "getitem_producer",
    "is_valid",
    "string_len",
    "chunked",
    "chunked_string",
    "batch_column",
)
BUILD_OPS = (
    "append_int",
    "append_null",
    "append_bool",
    "append_bytes",
    "append_view",
    "reserve",
    "append_no_reserve",
    "append_many",
    "append_many_masked",
    "append_many_nulls",
    "append_many_strings",
    "append_many_equivalent",
)
CALL_PRODUCERS = (
    "pyarrow_dense",
    "pyarrow_nullable",
    "chunked_array",
    "table",
    "record_batch",
    "array_capsule",
    "stream_capsule",
    "batch_stream",
    "polars_series",
    "from_any",
    "build_tiny",
)


# The feature each gated parameter needs.
READ_FEATURES = {
    "chunked": "columns",
    "chunked_string": "columns",
    "batch_column": "columns",
}
BUILD_FEATURES = {
    "append_many": "bulk_builders",
    "append_many_masked": "bulk_builders",
    "append_many_nulls": "bulk_builders",
    "append_many_strings": "bulk_builders",
}
CALL_FEATURES = {
    "chunked_array": "columns",
    "table": "columns",
    "record_batch": "columns",
}


@functools.cache
def _kernels() -> dict[str, Callable[..., Any]]:
    """The compiled loops, compiled once for the whole run."""
    nb = numba_module()
    import pyarrow.numba as apn
    from pyarrow.numba import is_valid, string_len
    from pyarrow.tests.numba_util import total

    @nb.njit
    def loop_getitem_optional(a: pa.Array | ArrayProducer) -> tuple[int, int]:
        acc = 0
        nulls = 0
        for i in range(len(a)):
            v = a[i]
            if v is None:
                nulls += 1
            else:
                acc += v
        return acc, nulls

    @nb.njit
    def loop_is_valid(a: pa.Array) -> int:
        acc = 0
        for i in range(len(a)):
            if is_valid(a, i):
                acc += a[i]
        return acc

    @nb.njit
    def loop_string_len(a: pa.Array | pa.ChunkedArray) -> int:
        acc = 0
        for i in range(len(a)):
            v = a[i]
            if v.valid:
                acc += string_len(v)
        return acc

    @nb.njit
    def loop_chunked(a: pa.ChunkedArray) -> int:
        acc = 0
        for i in range(len(a)):
            acc += a[i]
        return acc

    @nb.njit
    def loop_batch_column(b: pa.RecordBatch) -> int:
        column = b.column(0)
        acc = 0
        for i in range(len(b)):
            acc += column[i]
        return acc

    @nb.njit
    def loop_built(n: int) -> int:
        b = apn.Int64Builder()
        b.reserve(n)
        for i in range(n):
            b.append(i % 100)
        a = b.finish()
        acc = 0
        for i in range(len(a)):
            acc += a[i]
        return acc

    return {
        "loop_getitem_optional": loop_getitem_optional,
        "loop_is_valid": loop_is_valid,
        "loop_string_len": loop_string_len,
        "loop_chunked": loop_chunked,
        "loop_batch_column": loop_batch_column,
        "loop_built": loop_built,
        "total": total,
    }


@functools.cache
def _read_loops() -> dict[str, tuple[Callable[..., Any], Callable[[], object]]]:
    """op -> (jitted function, argument factory)"""
    kernels = _kernels()

    def producer() -> ArrayProducer:
        from pyarrow.tests.numba_util import ArrayProducer

        return ArrayProducer(dense_ints())

    return {
        "getitem_optional": (kernels["loop_getitem_optional"], nullable_ints),
        "getitem_dense": (kernels["loop_getitem_optional"], dense_ints),
        # a foreign typed nullable array without a bitmap: the guarded load
        "getitem_producer": (kernels["loop_getitem_optional"], producer),
        "is_valid": (kernels["loop_is_valid"], nullable_ints),
        "string_len": (kernels["loop_string_len"], strings),
        "chunked": (kernels["loop_chunked"], chunked_ints),
        "chunked_string": (kernels["loop_string_len"], chunked_strings),
        "batch_column": (kernels["loop_batch_column"], batch),
    }


class ReadPrimitives:
    """Per-element cost of each read accessor, ns per element."""

    param_names: ClassVar[list[str]] = ["op"]
    params: ClassVar[list[list[str]]] = [list(READ_OPS)]

    def setup(self, op: str) -> None:
        require(READ_FEATURES.get(op))
        self.func, factory = _read_loops()[op]
        self.arg_factory = factory
        self.arg = factory()
        self.func(self.arg)  # compile outside the timed region

    def time_read(self, op: str) -> None:
        self.func(self.arg)


@functools.cache
def _build_loops() -> dict[str, tuple[Callable[..., Any], Callable[[], object]]]:
    """op -> (jitted function, argument factory)"""
    nb = numba_module()
    import pyarrow.numba as apn

    @nb.njit
    def append_int(n: int) -> pa.Array:
        b = apn.Int64Builder()
        b.reserve(n)
        for i in range(n):
            b.append(i % 100)
        return b.finish()

    @nb.njit
    def append_null(n: int) -> pa.Array:
        b = apn.Int64Builder()
        b.reserve(n)
        for i in range(n):
            b.append(None)
        return b.finish()

    @nb.njit
    def append_bool(n: int) -> pa.Array:
        b = apn.BoolBuilder()
        b.reserve(n)
        for i in range(n):
            b.append(i % 3 == 0)
        return b.finish()

    @nb.njit
    def append_bytes(n: int) -> pa.Array:
        b = apn.StringBuilder()
        b.reserve(n)
        for _ in range(n):
            b.append(b"abcdefgh")
        return b.finish()

    @nb.njit
    def append_view(source: pa.Array) -> pa.Array:
        b = apn.StringBuilder()
        b.reserve(len(source))
        for i in range(len(source)):
            b.append(source[i])
        return b.finish()

    @nb.njit
    def reserve(n: int) -> pa.Array:
        b = apn.Int64Builder()
        b.reserve(n)
        return b.finish()

    @nb.njit
    def no_reserve(n: int) -> pa.Array:
        b = apn.Int64Builder()
        for i in range(n):
            b.append(i % 100)
        return b.finish()

    @nb.njit
    def append_many(values: NDArray[np.int64]) -> pa.Array:
        b = apn.Int64Builder()
        b.append_many(values)
        return b.finish()

    @nb.njit
    def append_many_masked(
        values: NDArray[np.int64], mask: NDArray[np.bool_]
    ) -> pa.Array:
        b = apn.Int64Builder()
        b.append_many(values, mask)
        return b.finish()

    @nb.njit
    def append_many_nulls(n: int) -> pa.Array:
        b = apn.Int64Builder()
        b.append_many_nulls(n)
        return b.finish()

    @nb.njit
    def append_many_strings(a: pa.Array) -> pa.Array:
        b = apn.StringBuilder()
        b.append_many(a)
        return b.finish()

    @nb.njit
    def append_many_equivalent(values: NDArray[np.int64]) -> pa.Array:
        """The per-element work append_many replaces, for the same result."""
        b = apn.Int64Builder()
        b.reserve(len(values))
        for i in range(len(values)):
            if i % 3:
                b.append(values[i])
            else:
                b.append(None)
        return b.finish()

    return {
        "append_int": (append_int, lambda: N),
        "append_null": (append_null, lambda: N),
        "append_bool": (append_bool, lambda: N),
        "append_bytes": (append_bytes, lambda: N),
        "append_view": (append_view, strings),
        "reserve": (reserve, lambda: N),
        "append_no_reserve": (no_reserve, lambda: N),
        "append_many": (append_many, dense_values),
        "append_many_strings": (append_many_strings, strings),
        "append_many_masked": (
            append_many_masked,
            lambda: (dense_values(), null_mask()),
        ),
        "append_many_nulls": (append_many_nulls, lambda: N),
        "append_many_equivalent": (append_many_equivalent, dense_values),
    }


class BuildPrimitives:
    """Per-element cost of each builder method, ns per element."""

    param_names: ClassVar[list[str]] = ["op"]
    params: ClassVar[list[list[str]]] = [list(BUILD_OPS)]

    def setup(self, op: str) -> None:
        require(BUILD_FEATURES.get(op))
        self.func, factory = _build_loops()[op]
        self.arg_factory = factory
        self.arg = factory()
        self.func(*self._call_args())  # compile, and time the growth path once

    def _call_args(self) -> tuple[object, ...]:
        return self.arg if isinstance(self.arg, tuple) else (self.arg,)

    def time_build(self, op: str) -> None:
        self.func(*self._call_args())


class DerivedBuild:
    """Same conditional square, including output allocation and mask packing."""

    param_names: ClassVar[list[str]] = ["method"]
    params: ClassVar[list[list[str]]] = [
        ["branching", "flagged", "generated", "numpy_bulk", "arrow"]
    ]

    def setup(self, method: str) -> None:
        require(
            "bulk_builders"
            if method in ("flagged", "generated", "numpy_bulk")
            else None
        )
        nb = numba_module()
        import pyarrow.numba as apn

        @nb.njit
        def square_at(
            i: int, values: NDArray[np.int64], limit: int
        ) -> tuple[int, bool]:
            v = values[i]
            return v * v, v <= limit

        @nb.njit
        def branching(values: NDArray[np.int64]) -> pa.Array:
            b = apn.Int64Builder()
            b.reserve(len(values))
            for v in values:
                if v <= 500:
                    b.append(v * v)
                else:
                    b.append(None)
            return b.finish()

        @nb.njit
        def flagged(values: NDArray[np.int64]) -> pa.Array:
            b = apn.Int64Builder()
            b.reserve(len(values))
            for v in values:
                b.append(v * v, v <= 500)
            return b.finish()

        @nb.njit
        def generated(values: NDArray[np.int64]) -> pa.Array:
            b = apn.Int64Builder()
            b.append_generated(len(values), square_at, (values, 500))
            return b.finish()

        @nb.njit
        def bulk(values: NDArray[np.int64], valid: NDArray[np.bool_]) -> pa.Array:
            b = apn.Int64Builder()
            b.append_many(values, valid)
            return b.finish()

        def numpy_bulk(values: NDArray[np.int64]) -> pa.Array:
            return bulk(values * values, values <= 500)

        def arrow(values: pa.Array) -> pa.Array:
            return pc.if_else(
                pc.less_equal(values, 500), pc.multiply(values, values), None
            )

        values = np.random.default_rng(0).integers(0, 1000, N)
        self.values = pa.array(values) if method == "arrow" else values
        self.func = {
            "branching": branching,
            "flagged": flagged,
            "generated": generated,
            "numpy_bulk": numpy_bulk,
            "arrow": arrow,
        }[method]
        # Compile outside the timed region and verify equal consumer results.
        result = self.func(self.values[:17])
        expected = [int(v * v) if v <= 500 else None for v in values[:17]]
        assert result.to_pylist() == expected

    def time_build(self, method: str) -> None:
        self.func(self.values)

    def peakmem_build(self, method: str) -> None:
        self.func(self.values)


@functools.cache
def _call_cases() -> dict[str, tuple[Callable[..., Any], Callable[[], object]]]:
    """producer -> (callable, argument factory); imports the producer libs."""
    import importlib.util

    nb = numba_module()
    import pyarrow.numba as apn
    from pyarrow.numba import from_any

    kernels = _kernels()
    total = kernels["total"]

    def polars_series() -> Series:
        if importlib.util.find_spec("polars") is None:
            raise Unavailable("polars is not installed")
        import polars as pl

        from pyarrow.numba import register_producer

        register_producer(pl.Series)
        return pl.Series("x", [1, 2, 3])

    def array_producer() -> ArrayProducer:
        from pyarrow.tests.numba_util import ArrayProducer

        return ArrayProducer(dense_ints(3))

    def stream_producer() -> StreamProducer:
        from pyarrow.tests.numba_util import StreamProducer

        return StreamProducer(pa.chunked_array([[1, 2, 3]]))

    def batch_stream() -> StreamProducer:
        from pyarrow.tests.numba_util import StreamProducer

        return StreamProducer(pa.table({"x": [1, 2, 3]}))

    @nb.njit
    def batch_total(b: pa.RecordBatch) -> int:
        return total(b.column(0))

    @nb.njit
    def build_tiny(n: int) -> pa.Array:
        b = apn.Int64Builder()
        for i in range(n):
            b.append(i + 1)
        return b.finish()

    return {
        "pyarrow_dense": (total, lambda: pa.array([1, 2, 3])),
        "pyarrow_nullable": (total, lambda: pa.array([1, None, 3], type=pa.int64())),
        "chunked_array": (
            total,
            lambda: pa.chunked_array([[1], [2, 3]], type=pa.int64()),
        ),
        "table": (total, lambda: pa.table({"x": [1, 2, 3]})),
        "record_batch": (
            batch_total,
            lambda: pa.record_batch(
                {
                    "x": pa.array([1, 2, 3]),
                    "y": pa.array([1.5, 2.5, 3.5]),
                    "z": pa.array(["a", "b", "c"]),
                }
            ),
        ),
        "array_capsule": (total, array_producer),
        "stream_capsule": (total, stream_producer),
        "batch_stream": (total, batch_stream),
        "polars_series": (total, polars_series),
        "from_any": (from_any, polars_series),
        # ctor + finish + box of a three-element array
        "build_tiny": (build_tiny, lambda: 3),
    }


class CallOverhead:
    """Python glue per call: typeof + unbox + box, microseconds."""

    param_names: ClassVar[list[str]] = ["producer"]
    params: ClassVar[list[list[str]]] = [list(CALL_PRODUCERS)]

    def setup(self, producer: str) -> None:
        require(CALL_FEATURES.get(producer))
        self.func, factory = _call_cases()[producer]
        self.arg = factory()
        self.func(self.arg)  # compile outside the measured region

    def time_call(self, producer: str) -> None:
        self.func(self.arg)


@functools.cache
def _boolean_loops() -> dict[str, Callable[..., Any]]:
    nb = numba_module()

    @nb.njit
    def sum_values(a: pa.Array | pa.ChunkedArray) -> int | None:
        return a.sum()

    @nb.njit
    def count_values(a: pa.Array | pa.ChunkedArray) -> int:
        return a.count()

    @nb.njit
    def any_value(a: pa.Array | pa.ChunkedArray) -> bool | None:
        return a.any()

    @nb.njit
    def all_values(a: pa.Array | pa.ChunkedArray) -> bool | None:
        return a.all()

    @nb.njit
    def sum_nulls(a: pa.Array | pa.ChunkedArray) -> tuple[int, int]:
        total = a.sum()
        return (0 if total is None else total), len(a) - a.count()

    return {
        "sum": sum_values,
        "count": count_values,
        "any": any_value,
        "all": all_values,
        "sum_nulls": sum_nulls,
    }


def _boolean_input(dataset: str) -> pa.Array | pa.ChunkedArray:
    n = N + 7 if dataset == "slice" else N
    indices = np.arange(n)
    values = indices % 2 == 0
    mask = None
    if dataset in ("nullable", "slice", "chunked"):
        mask = indices % 3 == 0
    elif dataset == "all_true":
        values[:] = True
    elif dataset == "all_false":
        values[:] = False
    elif dataset == "all_null":
        mask = np.ones(n, dtype=np.bool_)
    arg = pa.array(values, mask=mask)
    if dataset == "slice":
        arg = arg.slice(7, N)
    elif dataset == "chunked":
        arg = pa.chunked_array(
            [arg[i * N // 8:(i + 1) * N // 8] for i in range(8)]
        )
    return arg


_ARROW_BOOLEAN: dict[str, Callable[[Any], object]] = {
    "sum": lambda a: pc.sum(a).as_py(),
    "count": lambda a: pc.count(a).as_py(),
    "any": lambda a: pc.any(a).as_py(),
    "all": lambda a: pc.all(a).as_py(),
    "sum_nulls": lambda a: (pc.sum(a, min_count=0).as_py(), a.null_count),
}


class BooleanReductions:
    """Word-at-a-time reductions, including the Python/native boundary."""

    param_names: ClassVar[list[str]] = ["operation", "dataset"]
    params: ClassVar[list[list[str]]] = [
        ["sum", "count", "any", "all", "sum_nulls"],
        ["dense", "nullable", "slice", "chunked", "all_true", "all_false", "all_null"],
    ]

    def setup(self, operation: str, dataset: str) -> None:
        require("boolean_reductions")
        self.arg = _boolean_input(dataset)
        self.func = _boolean_loops()[operation]
        assert self.func(self.arg) == _ARROW_BOOLEAN[operation](self.arg)

    def time_reduce(self, operation: str, dataset: str) -> None:
        self.func(self.arg)


class ArrowBooleanReductions:
    """The pyarrow.compute reference for ``BooleanReductions``."""

    param_names: ClassVar[list[str]] = BooleanReductions.param_names
    params: ClassVar[list[list[str]]] = BooleanReductions.params

    def setup(self, operation: str, dataset: str) -> None:
        self.arg = _boolean_input(dataset)
        self.func = _ARROW_BOOLEAN[operation]

    def time_reduce(self, operation: str, dataset: str) -> None:
        self.func(self.arg)
