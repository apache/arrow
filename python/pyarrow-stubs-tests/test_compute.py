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

import datetime as dt

from collections.abc import Hashable
from decimal import Decimal
from types import EllipsisType
from typing import TYPE_CHECKING, TypeAlias

import pytest

import pyarrow as pa
import pyarrow.compute as pc
from pyarrow.lib import BaseListArray, Buffer

from _check import assert_type, check

# Result types of the compute functions, built like the private aliases in
# compute.pyi.
_IntegerScalar: TypeAlias = (
    pa.Int8Scalar
    | pa.Int16Scalar
    | pa.Int32Scalar
    | pa.Int64Scalar
    | pa.UInt8Scalar
    | pa.UInt16Scalar
    | pa.UInt32Scalar
    | pa.UInt64Scalar
)
_FloatScalar: TypeAlias = pa.HalfFloatScalar | pa.FloatScalar | pa.DoubleScalar
_DecimalScalar: TypeAlias = (
    pa.Decimal32Scalar
    | pa.Decimal64Scalar
    | pa.Decimal128Scalar
    | pa.Decimal256Scalar
)
_NumericScalar: TypeAlias = _IntegerScalar | _FloatScalar | _DecimalScalar
_TemporalScalar: TypeAlias = (
    pa.Date32Scalar
    | pa.Date64Scalar
    | pa.Time32Scalar
    | pa.Time64Scalar
    | pa.TimestampScalar
    | pa.DurationScalar
    | pa.MonthDayNanoIntervalScalar
)
_StringScalar: TypeAlias = pa.StringScalar | pa.LargeStringScalar | pa.StringViewScalar
_BinaryScalar: TypeAlias = (
    pa.BinaryScalar
    | pa.LargeBinaryScalar
    | pa.BinaryViewScalar
    | pa.FixedSizeBinaryScalar
)
_ListScalar: TypeAlias = (
    pa.ListScalar
    | pa.LargeListScalar
    | pa.ListViewScalar
    | pa.LargeListViewScalar
    | pa.FixedSizeListScalar
)
_TemporalArray: TypeAlias = (
    pa.Date32Array
    | pa.Date64Array
    | pa.Time32Array
    | pa.Time64Array
    | pa.TimestampArray
    | pa.DurationArray
    | pa.MonthDayNanoIntervalArray
)
_DecimalArray: TypeAlias = (
    pa.Decimal32Array
    | pa.Decimal64Array
    | pa.Decimal128Array
    | pa.Decimal256Array
)
_StringArray: TypeAlias = pa.StringArray | pa.LargeStringArray | pa.StringViewArray
_BinaryArray: TypeAlias = (
    pa.BinaryArray
    | pa.LargeBinaryArray
    | pa.BinaryViewArray
    | pa.FixedSizeBinaryArray
)
# Every compute function returns these for chunked array or expression input
_Out: TypeAlias = pa.ChunkedArray | pc.Expression

_FloatResult: TypeAlias = _FloatScalar | pa.FloatingPointArray | _Out
_FloatOrDecimalResult: TypeAlias = (
    _FloatScalar
    | _DecimalScalar
    | pa.FloatingPointArray
    | _DecimalArray
    | _Out
)
_NumericResult: TypeAlias = _NumericScalar | pa.NumericArray | _DecimalArray | _Out
_SignResult: TypeAlias = (
    pa.Int8Scalar | pa.Int64Scalar | _FloatScalar | pa.NumericArray | _Out
)
_NumericOrDurationResult: TypeAlias = (
    _NumericScalar
    | pa.DurationScalar
    | pa.NumericArray
    | _DecimalArray
    | _Out
)
_NumericOrTemporalResult: TypeAlias = (
    _NumericScalar
    | _TemporalScalar
    | pa.NumericArray
    | _DecimalArray
    | pa.MonthDayNanoIntervalArray
    | _Out
)
_NumericTemporalOrBinaryResult: TypeAlias = (
    _NumericScalar
    | _TemporalScalar
    | _StringScalar
    | _BinaryScalar
    | pa.NumericArray
    | _DecimalArray
    | pa.MonthDayNanoIntervalArray
    | _StringArray
    | _BinaryArray
    | _Out
)
_TemporalResult: TypeAlias = _TemporalScalar | _TemporalArray | _Out
_StringResult: TypeAlias = _StringScalar | _StringArray | _Out
_StringOrBinaryResult: TypeAlias = (
    _StringScalar
    | _BinaryScalar
    | _StringArray
    | _BinaryArray
    | _Out
)
_ListResult: TypeAlias = _ListScalar | BaseListArray | _Out
_Int32Or64Result: TypeAlias = (
    pa.Int32Scalar
    | pa.Int64Scalar
    | pa.Int32Array
    | pa.Int64Array
    | _Out
)
_BooleanResult: TypeAlias = pa.BooleanScalar | pa.BooleanArray | _Out
_ScalarOrArrayResult: TypeAlias = pa.Scalar | pa.Array | _Out

_Quantile: TypeAlias = pa.NumericArray | _DecimalArray

_Numeric: TypeAlias = (
    pa.NumericArray
    | pa.Decimal32Array
    | pa.Decimal64Array
    | pa.Decimal128Array
    | pa.Decimal256Array
    | pa.ChunkedArray
)

_NumericOrTemporal: TypeAlias = _Quantile | pa.MonthDayNanoIntervalArray


def test_expression() -> None:
    # Field references and literals
    field = pc.field("a")
    check(assert_type(field, pc.Expression), pc.Expression)
    check(assert_type(pc.field("a", "b"), pc.Expression), pc.Expression)
    check(assert_type(pc.field(("a", 0)), pc.Expression), pc.Expression)
    # bytes are only valid as components of a nested field reference
    check(assert_type(pc.field("a", b"b"), pc.Expression), pc.Expression)
    check(assert_type(pc.field(("a", b"b")), pc.Expression), pc.Expression)
    check(assert_type(pc.scalar(1), pc.Expression), pc.Expression)

    # Operators and methods build expressions
    check(assert_type(field > 1, pc.Expression), pc.Expression)
    check(assert_type(field == 1, pc.Expression), pc.Expression)
    check(assert_type(field != 1, pc.Expression), pc.Expression)
    check(assert_type((field > 1) & (field < 3), pc.Expression), pc.Expression)
    check(assert_type(~(field > 1), pc.Expression), pc.Expression)
    check(assert_type(field + 1, pc.Expression), pc.Expression)
    check(assert_type(field / 2, pc.Expression), pc.Expression)
    check(assert_type(field.isin([1, 2]), pc.Expression), pc.Expression)
    check(assert_type(field.is_null(nan_is_null=True), pc.Expression),
          pc.Expression)
    check(assert_type(field.cast(pa.int64()), pc.Expression), pc.Expression)
    check(assert_type(field.cast("int64", safe=False), pc.Expression),
          pc.Expression)
    check(assert_type(field.equals(pc.field("a")), bool), bool)

    # Element-wise compute functions on an expression build an expression
    check(assert_type(pc.abs(field), _NumericOrDurationResult), pc.Expression)
    check(assert_type(pc.utf8_upper(field), _StringResult), pc.Expression)

    if TYPE_CHECKING:
        # Expressions define __eq__ and are unhashable.
        _: Hashable = field  # type: ignore[assignment]  # ty: ignore[invalid-assignment]  # noqa: E501
        field.cast(1)  # type: ignore[arg-type]
        pc.field(1.0)  # type: ignore[call-overload]
        pc.field(b"a")  # type: ignore[call-overload]


def test_expression_substrait() -> None:
    pytest.importorskip("pyarrow._substrait")
    schema = pa.schema([("a", pa.int64())])
    message = pc.field("a").to_substrait(schema)
    check(assert_type(message, memoryview), memoryview)

    expr = pc.Expression.from_substrait(message)
    check(assert_type(expr, pc.Expression), pc.Expression)

    class Message:
        def SerializeToString(self) -> bytes:
            return bytes(message)

    check(assert_type(pc.Expression.from_substrait(bytes(message)), pc.Expression),
          pc.Expression)
    from_buffer = pc.Expression.from_substrait(pa.py_buffer(message))
    check(assert_type(from_buffer, pc.Expression), pc.Expression)
    check(assert_type(pc.Expression.from_substrait(Message()), pc.Expression),
          pc.Expression)


def test_functions() -> None:
    func = pc.get_function("sum")
    check(assert_type(func, pc.Function), pc.Function)
    check(assert_type(func.name, str), str)
    check(assert_type(func.arity, int | EllipsisType), int)
    check(assert_type(func.num_kernels, int), int)
    check(assert_type(pc.list_functions(), list[str]), list)
    check(assert_type(pc.function_registry(), pc.FunctionRegistry),
          pc.FunctionRegistry)

    check(pc.call_function("add", (2, 1)), pa.Int64Scalar)
    func = pc.get_function("add")
    assert isinstance(func, pc.ScalarFunction)
    check(assert_type(func.kernels, list[pc.ScalarKernel]), list)
    check(assert_type(func.kernels[0], pc.ScalarKernel), pc.ScalarKernel)

    in_types = {"x": pa.int64()}
    pc.register_scalar_function(
        lambda ctx, x: x, "stubs_test_identity",
        {"summary": "identity", "description": "Return the input."},
        in_types, pa.int64(),
    )


def test_options() -> None:
    # Cast options
    check(assert_type(pc.CastOptions.safe(pa.int64()), pc.CastOptions),
          pc.CastOptions)
    check(assert_type(pc.CastOptions.safe("int64"), pc.CastOptions),
          pc.CastOptions)
    check(assert_type(pc.CastOptions.safe().is_safe(), bool), bool)

    # String parameters also accept bytes
    check(assert_type(pc.JoinOptions(null_replacement=b""), pc.JoinOptions),
          pc.JoinOptions)
    check(assert_type(pc.MatchSubstringOptions(b"ab"), pc.MatchSubstringOptions),
          pc.MatchSubstringOptions)
    check(assert_type(pc.PadOptions(3, b"*"), pc.PadOptions), pc.PadOptions)
    check(assert_type(pc.ZeroFillOptions(3, b"0"), pc.ZeroFillOptions),
          pc.ZeroFillOptions)
    check(assert_type(pc.StrftimeOptions(b"%Y", locale=b"C"), pc.StrftimeOptions),
          pc.StrftimeOptions)

    check(assert_type(pc.ScalarAggregateOptions(skip_nulls=False),
                      pc.ScalarAggregateOptions),
          pc.ScalarAggregateOptions)

    # Cumulative_* functions accept float for start parameter
    check(assert_type(pc.CumulativeOptions(start=1.25, skip_nulls=False),
                      pc.CumulativeOptions),
          pc.CumulativeOptions)

    # Sort keys refer to a column by name or index
    check(assert_type(pc.SortOptions([("a", "ascending", "at_start")]),
                      pc.SortOptions),
          pc.SortOptions)
    check(assert_type(pc.SortOptions([(0, "ascending", "at_start")]),
                      pc.SortOptions),
          pc.SortOptions)
    check(assert_type(pc.SelectKOptions(1, [("a", "ascending", "at_end")]),
                      pc.SelectKOptions),
          pc.SelectKOptions)

    # Struct fields: metadata may be None, fields by name or index
    md = pa.KeyValueMetadata({"k": "v"})
    check(assert_type(pc.MakeStructOptions(["a", "b"], field_metadata=[None, md]),
                      pc.MakeStructOptions),
          pc.MakeStructOptions)
    check(assert_type(pc.StructFieldOptions((0, 1)), pc.StructFieldOptions),
          pc.StructFieldOptions)
    check(assert_type(pc.StructFieldOptions(["a", "b"]), pc.StructFieldOptions),
          pc.StructFieldOptions)

    # Other parameter types: ChunkedArray value set, hashable seed, Literals
    check(assert_type(pc.SetLookupOptions(pa.chunked_array([[1, 2]])),
                      pc.SetLookupOptions),
          pc.SetLookupOptions)
    check(assert_type(pc.RandomOptions(initializer="seed"), pc.RandomOptions),
          pc.RandomOptions)
    check(assert_type(pc.SearchSortedOptions(side="right"),
                      pc.SearchSortedOptions),
          pc.SearchSortedOptions)

    # Options can be serialized
    options = pc.RoundOptions(2, round_mode="half_up")
    check(assert_type(options.serialize(), Buffer), Buffer)

    if TYPE_CHECKING:
        pc.CastOptions("int64")  # type: ignore[arg-type]
        pc.RoundOptions(2, round_mode="nearest")  # type: ignore[arg-type]
        pc.SetLookupOptions(pa.scalar(2))  # type: ignore[arg-type]
        pc.SearchSortedOptions(side="middle")  # type: ignore[arg-type]
        _: Hashable = options  # type: ignore[assignment]  # ty: ignore[invalid-assignment]  # noqa: E501


def test_array_wise_functions() -> None:
    arr = pa.array([3, 1, 2])
    table = pa.table({"a": [3, 1, 2]})

    # Sorts and selections
    check(assert_type(pc.array_sort_indices(arr), pa.UInt64Array | pa.ChunkedArray),
          pa.UInt64Array)
    check(assert_type(pc.array_sort_indices(pa.chunked_array([[3, 1], [2]])),
                      pa.UInt64Array | pa.ChunkedArray),
          pa.ChunkedArray)
    check(assert_type(pc.sort_indices(table, [("a", "descending")]),
                      pa.UInt64Array),
          pa.UInt64Array)
    check(assert_type(pc.sort_indices(table, [(0, "descending")]),
                      pa.UInt64Array),
          pa.UInt64Array)
    check(assert_type(pc.top_k_unstable(arr, 2), pa.UInt64Array), pa.UInt64Array)
    check(assert_type(pc.top_k_unstable(table, 2, [pc.field("a")]), pa.UInt64Array),
          pa.UInt64Array)
    check(assert_type(pc.bottom_k_unstable(table, 2, ["a"], ["at_end"]),
                      pa.UInt64Array),
          pa.UInt64Array)
    check(assert_type(pc.indices_nonzero(arr), pa.UInt64Array),
          pa.UInt64Array)
    check(assert_type(pc.value_counts(arr), pa.StructArray),
          pa.StructArray)

    # Filters keep the input kind: table or array
    mask = pa.array([True, False, True])
    check(assert_type(pc.filter(table, mask), pa.Table), pa.Table)
    check(assert_type(pc.drop_null(table), pa.Table), pa.Table)

    # Python lists and tuples accepted
    check(assert_type(pc.winsorize([10, 4, 0], 0.1, 0.8), _Numeric), pa.Array)
    dictionary = pc.dictionary_encode(["a", "b", "a"])
    check(assert_type(dictionary, pa.DictionaryArray | pa.ChunkedArray),
          pa.DictionaryArray)
    check(assert_type(pc.dictionary_encode(pa.scalar("a")),
                      pa.DictionaryArray | pa.ChunkedArray),
          pa.DictionaryArray)
    check(assert_type(pc.dictionary_decode(dictionary), pa.Array | pa.ChunkedArray),
          pa.StringArray)
    check(assert_type(pc.unique([1, 2, 1]), pa.Array), pa.Int64Array)
    check(assert_type(pc.unique(pa.scalar("b")), pa.Array), pa.StringArray)
    check(assert_type(pc.unique(pa.chunked_array([[1], [2]])), pa.Array), pa.Int64Array)
    check(assert_type(pc.array_filter([1, 2, 3], [True, False, False]),
                      pa.Array | pa.ChunkedArray), pa.Int64Array)
    check(assert_type(pc.inverse_permutation([1, 2, 0]),
                      pa.IntegerArray | pa.ChunkedArray), pa.Int64Array)
    check(assert_type(pc.scatter([True, True, False, True], [0, 1, 3, 2]),
                      pa.Array | pa.ChunkedArray), pa.BooleanArray)
    batch = pa.record_batch({"a": [3, 1, 2]})
    check(assert_type(pc.take(batch, [0]), pa.RecordBatch), pa.RecordBatch)
    check(assert_type(pc.partition_nth_indices([3, 1, 2], pivot=1), pa.UInt64Array),
          pa.UInt64Array)
    check(assert_type(pc.search_sorted([1, 2, 3], [0, 1, 2]),
                      pa.UInt64Scalar | pa.UInt64Array),
          pa.UInt64Array)
    # Chunked needles give a plain array
    check(assert_type(pc.search_sorted([1, 2, 3], pa.chunked_array([[0], [2]])),
                      pa.UInt64Scalar | pa.UInt64Array),
          pa.UInt64Array)

    # Containment tests
    check(assert_type(pc.indices_nonzero(1), pa.UInt64Array), pa.UInt64Array)
    check(assert_type(pc.indices_nonzero(pa.scalar(True)), pa.UInt64Array),
          pa.UInt64Array)

    # Structural transforms
    check(assert_type(pc.list_contains([[1, 2, 3]], 1), _BooleanResult),
          pa.BooleanArray)
    check(
        assert_type(
            pc.list_contains(pa.chunked_array([[[1, 2, 3]]]), 1),
            _BooleanResult,
        ),
        pa.ChunkedArray,
    )
    check(assert_type(pc.list_element([[1, 2, 3]], 1), _ScalarOrArrayResult),
          pa.Int64Array)
    check(assert_type(pc.list_flatten([[1, 2], [3]]), pa.Array | pa.ChunkedArray),
          pa.Int64Array)
    check(assert_type(pc.list_flatten(pa.scalar([1, 2])), pa.Array | pa.ChunkedArray),
          pa.Int64Array)
    check(assert_type(pc.list_parent_indices(pa.chunked_array([[[1, 2], [3]]])),
                      pa.Int64Array | pa.ChunkedArray),
          pa.ChunkedArray)
    check(assert_type(pc.list_slice(pa.scalar([1, 2, 3]), 1), _ListResult),
          pa.ListScalar)
    check(
        assert_type(
            pc.struct_field(pa.array([{"a": 1}]), ("a",)),
            _ScalarOrArrayResult,
        ),
        pa.Array,
    )

    # Replace functions always return arrays
    check(assert_type(pc.fill_null_forward([1, None]), pa.Array | pa.ChunkedArray),
          pa.Int64Array)
    check(assert_type(pc.fill_null_backward([None, 1]), pa.Array | pa.ChunkedArray),
          pa.Int64Array)
    # Replacements as an array, a scalar or a Python list
    check(assert_type(pc.replace_with_mask(arr, mask, pa.array([10, 30])),
                      pa.Array | pa.ChunkedArray),
          pa.Int64Array)
    check(
        assert_type(
            pc.replace_with_mask(arr, mask, pa.scalar(10)),
            pa.Array | pa.ChunkedArray,
        ),
        pa.Int64Array,
    )
    check(
        assert_type(
            pc.replace_with_mask(arr, mask, [10, 30]),
            pa.Array | pa.ChunkedArray,
        ),
        pa.Int64Array,
    )
    replacements = [10, 30, 20]
    check(assert_type(pc.replace_with_mask(arr, True, replacements),
                      pa.Array | pa.ChunkedArray), pa.Int64Array)
    check(assert_type(pc.replace_with_mask(arr, pa.scalar(False), replacements),
                      pa.Array | pa.ChunkedArray), pa.Int64Array)

    # Cumulative mean always returns doubles, even for integer input
    check(assert_type(pc.cumulative_mean([1, 2, 3]), pa.DoubleArray | pa.ChunkedArray),
          pa.DoubleArray)

    # Pairwise functions
    check(assert_type(pc.pairwise_diff([1, 3, 6]), _NumericOrTemporal), pa.Int64Array)

    if TYPE_CHECKING:
        pc.top_k_unstable(arr, "2")  # type: ignore[arg-type]
        pc.top_k_unstable([3, 1, 2], 2)  # type: ignore[arg-type]
        pc.sort_indices(table, [("a", "up")])  # type: ignore[list-item]
        # TODO(GH-55775):
        # pc.partition_nth_indices(
        #     pa.chunked_array([[3, 1], [2]]), pivot=1)
        # Only lists, tuples and NumPy arrays are converted to arrays (_ArrayLike)
        pc.cumulative_sum(range(3))  # type: ignore[arg-type]
        # Vector and meta functions can't be evaluated as expressions, e.g.
        # ds.dataset(table).to_table(columns={"r": ...}) fails for them
        pc.filter(pc.field("a"), pc.field("b"))  # type: ignore[call-overload]  # ty: ignore[no-matching-overload]  # noqa: E501
        pc.pairwise_diff(pa.chunked_array([[1, 3, 6]]))  # type: ignore[arg-type]
        pc.variance(range(3))  # type: ignore[arg-type]
        pc.round("abc")  # type: ignore[arg-type]


def test_element_wise_functions() -> None:
    import numpy as np
    arr = pa.array([3, 1, 2])

    check(assert_type(pc.random(3), pa.DoubleArray), pa.DoubleArray)

    # Python literals, lists and tuples accepted
    check(assert_type(pc.abs([1, 2]), _NumericOrDurationResult), pa.Int64Array)
    check(assert_type(pc.abs((1.5, -2.5)), _NumericOrDurationResult), pa.DoubleArray)
    check(assert_type(pc.abs(1), _NumericOrDurationResult), pa.Int64Scalar)
    check(assert_type(pc.abs_checked(-2.5), _NumericOrDurationResult), pa.DoubleScalar)
    check(assert_type(pc.add(-2.5, 1.5), _NumericOrTemporalResult), pa.DoubleScalar)
    check(assert_type(pc.add_checked([2.5, 3.5], 1), _NumericOrTemporalResult),
          pa.DoubleArray)
    check(assert_type(pc.exp(2.5), _FloatResult), pa.DoubleScalar)
    check(assert_type(pc.exp([1, 2]), _FloatResult), pa.DoubleArray)
    check(assert_type(pc.divide([1, 2, 3], 1), _NumericOrTemporalResult), pa.Int64Array)
    check(assert_type(pc.divide(arr, 2.5), _NumericOrTemporalResult), pa.Array)
    check(assert_type(pc.hypot([1, 2, 3], 1), _FloatResult), pa.DoubleArray)
    check(assert_type(pc.modulo([7, -7], [3, 3]), _NumericResult), pa.Int64Array)
    check(assert_type(pc.power(arr, 2), _NumericResult), pa.Array)
    check(assert_type(pc.sqrt(pa.chunked_array([[1], [2, 3]])), _FloatResult),
          pa.ChunkedArray)
    check(assert_type(pc.is_valid([1.1]), _BooleanResult), pa.BooleanArray)
    check(assert_type(pc.true_unless_null(1.1), _BooleanResult), pa.BooleanScalar)
    check(assert_type(pc.is_null("a"), _BooleanResult), pa.BooleanScalar)
    check(assert_type(pc.is_finite(1.5), _BooleanResult), pa.BooleanScalar)
    check(assert_type(pc.is_nan(1.5), _BooleanResult), pa.BooleanScalar)

    # decimal, datetime and numpy also accepted
    check(assert_type(pc.sqrt(Decimal("2.25")), _FloatResult), pa.DoubleScalar)
    check(
        assert_type(
            pc.add(dt.datetime(2026, 1, 1), dt.timedelta(days=1)),
            _NumericOrTemporalResult,
        ),
        pa.TimestampScalar,
    )
    check(assert_type(pc.add(arr, np.int64(1)), _NumericOrTemporalResult),
          pa.Int64Array)

    # Decimal input returns Int64Scalar
    check(assert_type(pc.sign(Decimal("1.5")), _SignResult), pa.Int64Scalar)

    # Bit-wise functions
    check(assert_type(pc.bit_wise_and([1, 1], [1, 1]), _NumericResult), pa.Int64Array)
    check(assert_type(pc.bit_wise_not([1, 1]), _NumericResult), pa.Int64Array)

    # Rounding returns floats, or decimals for decimal input
    check(assert_type(pc.ceil(1.5), _FloatOrDecimalResult), pa.DoubleScalar)
    check(assert_type(pc.floor([1, 2]), _FloatOrDecimalResult), pa.DoubleArray)
    check(assert_type(pc.trunc(pa.scalar(Decimal("1.5"))), _FloatOrDecimalResult),
          pa.Decimal128Scalar)
    check(assert_type(pc.trunc(pa.array([Decimal("1.5")])), _FloatOrDecimalResult),
          pa.Decimal128Array)
    check(assert_type(pc.round((1.5, 2.5)), _NumericResult), pa.Array)
    check(assert_type(pc.round([1.5, 2.5]), _NumericResult), pa.Array)

    # Logarithms return floats
    check(assert_type(pc.ln(pa.array([Decimal("1.5")])), _FloatResult), pa.DoubleArray)

    # Trigonometric functions return floats, also for decimal input
    # Python lists and tuples accepted
    check(assert_type(pc.sin([1, 2]), _FloatResult), pa.DoubleArray)
    check(assert_type(pc.acos(0.5), _FloatResult), pa.DoubleScalar)
    check(assert_type(pc.atan2(1.5, [1, 2]), _FloatResult), pa.DoubleArray)
    check(assert_type(pc.cosh(pa.array([Decimal("1.5")])), _FloatResult),
          pa.DoubleArray)
    check(assert_type(pc.acos([1.1, 1.1]), _FloatResult), pa.DoubleArray)
    check(assert_type(pc.atan2([1.1, 1.1], [1.1, 1.1]), _FloatResult), pa.DoubleArray)

    # Comparisons and selections accept Python literals of any type
    check(assert_type(pc.equal(pa.scalar("a"), "a"), _BooleanResult), pa.BooleanScalar)
    check(assert_type(pc.equal(True, False), _BooleanResult), pa.BooleanScalar)
    check(
        assert_type(
            pc.max_element_wise(pa.array(["a", "b"]), "c"),
            _NumericTemporalOrBinaryResult,
        ),
        pa.StringArray,
    )
    check(
        assert_type(
            pc.less(dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 2)),
            _BooleanResult,
        ),
        pa.BooleanScalar,
    )
    check(assert_type(pc.greater_equal(1.1, 2.2), _BooleanResult), pa.BooleanScalar)
    check(assert_type(pc.if_else(True, 1, 2), _ScalarOrArrayResult), pa.Int64Scalar)
    selected = pc.if_else([True, False], [1, 2], [3, 4])
    check(assert_type(selected, pa.Scalar | pa.Array | pa.ChunkedArray | pc.Expression),
          pa.Array)
    # An Expression as the first argument gives an Expression
    check(assert_type(pc.if_else(pc.field("a") > 1, 1, 2), _ScalarOrArrayResult),
          pc.Expression)
    check(assert_type(pc.if_else(np.bool_(True), 1, 2), _ScalarOrArrayResult),
          pa.Int64Scalar)
    check(assert_type(pc.choose(1, [1, 2], [3, 4]), _ScalarOrArrayResult),
          pa.Int64Array)
    check(
        assert_type(
            pc.fill_null(pa.array([1, None]), 5),
            pa.Scalar | pa.Array | pa.ChunkedArray,
        ),
        pa.Int64Array,
    )
    check(assert_type(pc.equal([1, 2, 1], [1, 2, 3]), _BooleanResult), pa.BooleanArray)

    check(
        assert_type(
            pc.make_struct(1, 'a', field_nullability=[True]),
            pa.StructScalar | pa.StructArray | _Out,
        ),
        pa.StructScalar,
    )
    check(
        assert_type(
            pc.make_struct(1, 'a', field_metadata=[None]),
            pa.StructScalar | pa.StructArray | _Out,
        ),
        pa.StructScalar,
    )
    struct_array = pc.make_struct([True, False], [False, None])
    check(
        assert_type(pc.case_when(struct_array, [1, 2], [12, 13]), _ScalarOrArrayResult),
        pa.Int64Array,
    )
    struct_scalar = pa.scalar({"a": False, "b": True})
    check(
        assert_type(
            pc.case_when(struct_scalar, ["foo"], ["bar"]),
            _ScalarOrArrayResult,
        ),
        pa.StringArray,
    )
    check(assert_type(pc.case_when(struct_scalar, 1, 2), _ScalarOrArrayResult),
          pa.Int64Scalar)
    check(assert_type(pc.case_when(struct_scalar, "a", "b"), _ScalarOrArrayResult),
          pa.StringScalar)
    check(
        assert_type(
            pc.case_when([{"a": True, "b": False}], [1.1], [3.3]),
            _ScalarOrArrayResult,
        ),
        pa.DoubleArray,
    )
    check(assert_type(pc.choose([1, 2, 1], "a", "b", "c"), _ScalarOrArrayResult),
          pa.StringArray)

    # Logical functions
    check(assert_type(pc.and_not([True], [False]), _BooleanResult), pa.BooleanArray)

    # String functions
    check(assert_type(pc.utf8_is_space([" "]), _BooleanResult), pa.BooleanArray)
    check(assert_type(pc.binary_repeat(pa.array(["a"]), (2,)), _StringOrBinaryResult),
          pa.Array)
    check(assert_type(pc.binary_repeat(b"foozfoo", [3]), _StringOrBinaryResult),
          pa.BinaryArray)
    check(
        assert_type(
            pc.replace_substring(b"foozfoo", "foo", "bar"),
            _StringOrBinaryResult,
        ),
        pa.BinaryScalar,
    )
    check(assert_type(pc.utf8_lpad(["a"], 3, b"*"), _StringResult), pa.StringArray)
    check(assert_type(pc.utf8_zero_fill(["1"], 3, b"0"), _StringResult),
          pa.StringArray)
    check(assert_type(pc.ascii_ltrim(["foozfoo"], b"foo"), _StringResult),
          pa.StringArray)
    check(assert_type(pc.split_pattern([b"foozfoo"], b"t"), _ListResult), pa.ListArray)
    check(assert_type(pc.split_pattern(b"foozfoo", b"t"), _ListResult), pa.ListScalar)
    check(
        assert_type(
            pc.extract_regex(b"a1", rb"(?P<letter>[ab])(?P<digit>\d)"),
            pa.StructScalar | pa.StructArray | _Out,
        ),
        pa.StructScalar,
    )
    check(assert_type(pc.binary_join([["a", "b"], ["c"]], "-"), _StringOrBinaryResult),
          pa.StringArray)
    check(
        assert_type(
            pc.binary_join(pc.field("a"), pc.field("sep")),
            _StringOrBinaryResult,
        ),
        pc.Expression,
    )
    check(
        assert_type(
            pc.binary_join_element_wise(["a", "b"], ["c", "d"], "-",
                                        null_replacement=b""),
            _StringOrBinaryResult,
        ),
        pa.Array,
    )

    # Containment tests
    check(assert_type(pc.count_substring([b"abcab"], "ab"), _Int32Or64Result),
          pa.Int32Array)
    check(assert_type(pc.ends_with([b"abcab"], "ab"), _BooleanResult), pa.BooleanArray)
    check(
        assert_type(
            pc.index_in([1, 2, 3], pa.array([1, 2])),
            pa.Int32Scalar | pa.Int32Array | _Out,
        ),
        pa.Int32Array,
    )
    check(assert_type(pc.is_in([1, 2, 3], pa.array([1, 2])), _BooleanResult),
          pa.BooleanArray)
    check(
        assert_type(
            pc.index_in(2, pa.array([1, 2])),
            pa.Int32Scalar | pa.Int32Array | _Out,
        ),
        pa.Int32Scalar,
    )
    check(assert_type(pc.is_in("a", pa.array(["a"])), _BooleanResult), pa.BooleanScalar)
    check(
        assert_type(
            pc.index_in_meta_binary([1, 2, 3], [1, 2]),
            pa.Int32Scalar | pa.Int32Array | pa.ChunkedArray,
        ),
        pa.Int32Array,
    )
    check(
        assert_type(
            pc.index_in_meta_binary(pa.scalar(2), [1, 2]),
            pa.Int32Scalar | pa.Int32Array | pa.ChunkedArray,
        ),
        pa.Int32Scalar,
    )
    check(
        assert_type(
            pc.is_in_meta_binary([1, 2, 3], [1, 2]),
            pa.BooleanScalar | pa.BooleanArray | pa.ChunkedArray,
        ),
        pa.BooleanArray,
    )
    check(
        assert_type(
            pc.is_in_meta_binary(2, [1, 2]),
            pa.BooleanScalar | pa.BooleanArray | pa.ChunkedArray,
        ),
        pa.BooleanScalar,
    )

    # Structural transforms
    check(assert_type(pc.list_value_length([[1], [1, 2]]), _Int32Or64Result),
          pa.Int32Array)

    # Conversions
    check(
        assert_type(
            pc.ceil_temporal([dt.datetime(2026, 11, 23, 10, 17)]),
            _TemporalResult,
        ),
        pa.TimestampArray,
    )
    check(
        assert_type(
            pc.floor_temporal(dt.datetime(2026, 11, 23, 10, 17)),
            _TemporalResult,
        ),
        pa.TimestampScalar,
    )
    check(assert_type(pc.cast(1, pa.float32()), pa.Scalar | pa.Array | pa.ChunkedArray),
          pa.FloatScalar)
    check(
        assert_type(
            pc.strftime(dt.datetime(2026, 11, 23), format="%Y-%m-%d"),
            pa.StringScalar | pa.StringArray | _Out,
        ),
        pa.StringScalar,
    )
    check(
        assert_type(
            pc.strftime(pc.field("ts"), format=b"%Y-%m-%d", locale=b"C"),
            pa.StringScalar | pa.StringArray | _Out,
        ),
        pc.Expression,
    )
    check(
        assert_type(
            pc.strptime(["5/1/2020", None, "12/13/1900"], format='%m/%d/%Y', unit='s'),
            pa.TimestampScalar | pa.TimestampArray | _Out,
        ),
        pa.TimestampArray,
    )
    check(
        assert_type(
            pc.strptime("5/1/2020", format=b'%m/%d/%Y', unit='s'),
            pa.TimestampScalar | pa.TimestampArray | _Out,
        ),
        pa.TimestampScalar,
    )
    ree = pc.run_end_encode([1, 1, None, None, None, 2, 2, 3])
    check(assert_type(ree, pa.RunEndEncodedArray | pa.ChunkedArray),
          pa.RunEndEncodedArray)
    check(assert_type(pc.run_end_decode(ree), pa.Array | pa.ChunkedArray), pa.Array)

    # Temporal
    date = dt.datetime(2026, 1, 1)
    check(assert_type(pc.day(date), pa.Int64Scalar | pa.Int64Array | _Out),
          pa.Int64Scalar)
    check(assert_type(pc.day([date]), pa.Int64Scalar | pa.Int64Array | _Out),
          pa.Int64Array)
    check(assert_type(pc.hour(date), pa.Int64Scalar | pa.Int64Array | _Out),
          pa.Int64Scalar)
    check(assert_type(pc.subsecond(date), pa.DoubleScalar | pa.DoubleArray | _Out),
          pa.DoubleScalar)
    check(assert_type(pc.is_leap_year((date,)), _BooleanResult), pa.BooleanArray)
    check(
        assert_type(pc.days_between(date, date), pa.Int64Scalar | pa.Int64Array | _Out),
        pa.Int64Scalar,
    )
    check(
        assert_type(
            pc.month_day_nano_interval_between([date], [date]),
            pa.MonthDayNanoIntervalScalar | pa.MonthDayNanoIntervalArray | _Out,
        ),
        pa.MonthDayNanoIntervalArray,
    )
    check(
        assert_type(
            pc.month_interval_between([date], [date]),
            pa.MonthIntervalScalar | pa.MonthIntervalArray | _Out,
        ),
        pa.MonthIntervalArray,
    )
    check(
        assert_type(
            pc.day_time_interval_between(date, date),
            pa.DayTimeIntervalScalar | pa.DayTimeIntervalArray | _Out,
        ),
        pa.DayTimeIntervalScalar,
    )
    check(
        assert_type(
            pc.years_between((date, ), (date, )),
            pa.Int64Scalar | pa.Int64Array | _Out,
        ),
        pa.Int64Array,
    )
    check(
        assert_type(
            pc.assume_timezone([date], timezone=b"UTC"),
            pa.TimestampScalar | pa.TimestampArray | _Out,
        ),
        pa.TimestampArray,
    )
    check(
        assert_type(
            pc.local_timestamp(date),
            pa.TimestampScalar | pa.TimestampArray | _Out,
        ),
        pa.TimestampScalar,
    )

    if TYPE_CHECKING:
        pc.is_in([1, 2, 3], pc.field("a"))  # type: ignore[arg-type]
        pc.random(3.14)  # type: ignore[arg-type]
        pc.make_struct(1, 'a', field_nullability=True)  # type: ignore[arg-type]
        # Fails when evaluated (ds.dataset(table).to_table(columns={"r": ...})):
        pc.run_end_encode(pc.field("a"))  # type: ignore[arg-type]
        pc.bit_wise_and(1.0, 1.0)  # type: ignore[arg-type]
        pc.bit_wise_not(1.0)  # type: ignore[arg-type]
        pc.add("a", 1)  # type: ignore[arg-type]
        pc.sqrt(dt.timedelta(days=1))  # type: ignore[arg-type]
        pc.if_else("yes", 1, 2)  # type: ignore[arg-type]
        pc.if_else(np.int_(1), 1, 2)  # type: ignore[arg-type]
        pc.index_in([1, 2, 3], value_set=pa.scalar(2))  # type: ignore[arg-type]
        pc.cast(pa.table({"a": [1]}), pa.float32())  # type: ignore[arg-type]
        pc.cast(pc.field("a"), "int64")  # type: ignore[arg-type]
        pc.add(arr, np.str_("a"))  # type: ignore[arg-type]
        pc.utf8_split_whitespace(b"a b")  # type: ignore[arg-type]


def test_agg_functions() -> None:
    import numpy as np

    arr = pa.array([3, 1, 2])
    scalar = pa.scalar(1)

    # Scalar input accepted
    check(assert_type(pc.count(scalar), pa.Int64Scalar), pa.Int64Scalar)
    check(assert_type(pc.count_distinct(scalar), pa.Int64Scalar), pa.Int64Scalar)
    check(assert_type(pc.first(scalar), pa.Scalar), pa.Int64Scalar)
    check(assert_type(pc.last(scalar), pa.Scalar), pa.Int64Scalar)
    check(assert_type(pc.first_last(scalar), pa.StructScalar), pa.StructScalar)

    # Aggregations return no expression
    check(assert_type(pc.mode(arr, n=2), pa.StructArray), pa.StructArray)

    # Quantile returns doubles, or the input type for "lower", "higher", "nearest"
    check(assert_type(pc.quantile(arr, q=[0.25, 0.75]), _Quantile), pa.DoubleArray)
    check(assert_type(pc.quantile(arr, interpolation="lower"), _Quantile),
          pa.Int64Array)

    # Python lists, tuples and NumPy arrays accepted
    check(assert_type(pc.variance([1, 2, 3]), pa.DoubleScalar), pa.DoubleScalar)
    check(assert_type(pc.variance((1, 2, 3)), pa.DoubleScalar), pa.DoubleScalar)
    check(assert_type(pc.variance(np.array([1.0, 2.0, 3.0])), pa.DoubleScalar),
          pa.DoubleScalar)
    check(assert_type(pc.first_last((1, 2)), pa.StructScalar), pa.StructScalar)
    check(assert_type(pc.all([True, False]), pa.BooleanScalar), pa.BooleanScalar)
    check(assert_type(pc.sum([1, 2, 3]), _NumericScalar), pa.Int64Scalar)
    check(assert_type(pc.first([1, 2]), pa.Scalar), pa.Int64Scalar)
    pivoted = pc.pivot_wider(np.array(["a", "b"]), [1, 2], key_names=["a", "b"])
    check(assert_type(pivoted, pa.StructScalar), pa.StructScalar)
    check(assert_type(pc.stddev((1.0, 2.0)), pa.DoubleScalar), pa.DoubleScalar)

    # A Python value accepted
    check(assert_type(pc.index(arr, 2), pa.Int64Scalar), pa.Int64Scalar)

    if TYPE_CHECKING:
        pc.pivot_wider("a", [1, 2], key_names=["a", "b"])  # type: ignore[arg-type]
        pc.stddev(pa.array([1.0, 2.0]), ddof=1.0)  # type: ignore[arg-type]
        # Aggregations can't be evaluated as expressions, e.g. evaluating
        # pc.sum(pc.field("a")) in ds.dataset(table).to_table(columns=...) fails:
        pc.sum(pc.field("a"))  # type: ignore[arg-type]
