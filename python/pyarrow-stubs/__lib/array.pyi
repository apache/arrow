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

import builtins
from collections.abc import Collection, Iterable, Iterator, Sequence
from typing import (
    Any,
    ClassVar,
    Generic,
    Self,
    SupportsIndex,
    TypeVar,
    overload,
)

import numpy as np
import pandas as pd
from numpy.typing import NDArray

from pyarrow._compute import CastOptions
from pyarrow._stubs_typing import (
    ArrayConstructorInput,
    ArrayOrChunkedArray,
    Indices,
    MapsAsPydicts,
    Mask,
    NonChunkedIndices,
    NonChunkedMask,
    NullEncoding,
    NullPlacement,
    NullSelectionBehavior,
    NumericLiteral,
    Order,
    TemporalLiteral,
)
from pyarrow.lib import (
    BaseExtensionType,
    Buffer,
    ChunkedArray,
    DataType,
    Device,
    DeviceAllocationType,
    Field,
    Int64Scalar,
    MemoryManager,
    MemoryPool,
    Scalar,
    Tensor,
    _Weakrefable,
)
from typing_extensions import CapsuleType

# Return type Array, as most callers get that.
# At runtime it returns ChunkedArray only for binary overflow or when
# __arrow_array__ returns 2+ chunks (GH-55499)
def array(
    obj: ArrayConstructorInput,
    type: Any | None = None,
    mask: Array | Iterable[bool] | NDArray[np.bool_] | None = None,
    size: int | None = None,
    from_pandas: bool | None = None,
    safe: bool = True,
    memory_pool: MemoryPool | None = None,
) -> Array: ...
@overload
def asarray(values: ChunkedArray, type: Any | None = None) -> ChunkedArray: ...
@overload
def asarray(
    values: ArrayConstructorInput,
    type: Any | None = None,
) -> Array: ...
def nulls(
    size: int,
    type: Any | None = None,
    memory_pool: MemoryPool | None = None,
) -> Array: ...
def repeat(
    value: Any,
    size: int,
    memory_pool: MemoryPool | None = None,
) -> Array: ...
def infer_type(
    values: Sequence[Any] | NDArray[Any],
    mask: Mask | None = None,
    from_pandas: bool = False,
) -> DataType: ...

class ArrayStatistics(_Weakrefable):
    @property
    def null_count(self) -> int | None: ...
    @property
    def distinct_count(self) -> int | None: ...
    @property
    def is_null_count_exact(self) -> bool | None: ...
    @property
    def is_distinct_count_exact(self) -> bool | None: ...
    @property
    def min(self) -> Any | None: ...
    @property
    def is_min_exact(self) -> bool | None: ...
    @property
    def max(self) -> Any | None: ...
    @property
    def is_max_exact(self) -> bool | None: ...

# to_pandas() arrays return Series, tables return DataFrame
_PandasT = TypeVar("_PandasT", pd.Series, pd.DataFrame)

class _PandasConvertible(_Weakrefable, Generic[_PandasT]):
    def to_pandas(
        self,
        memory_pool: MemoryPool | None = None,
        categories: Collection[str] | None = None,
        strings_to_categorical: bool = False,
        zero_copy_only: bool = False,
        integer_object_nulls: bool = False,
        date_as_object: bool = True,
        timestamp_as_object: bool = False,
        use_threads: bool = True,
        deduplicate_objects: bool = True,
        ignore_metadata: bool = False,
        safe: bool = True,
        split_blocks: bool = False,
        self_destruct: bool = False,
        maps_as_pydicts: MapsAsPydicts | None = None,
        types_mapper: Any = None,  # Callable[[DataType], ExtensionDtype | None] | None
        coerce_temporal_nanoseconds: bool = False,
    ) -> _PandasT: ...

class Array(_PandasConvertible[pd.Series]):
    __hash__: ClassVar[None]  # type: ignore[assignment]
    def diff(self, other: Array) -> str: ...
    def cast(
        self,
        target_type: DataType | str | None = None,
        safe: bool | None = None,
        options: CastOptions | None = None,
        memory_pool: MemoryPool | None = None,
    ) -> Array: ...
    def view(self, target_type: DataType | str) -> Array: ...
    def sum(self, **kwargs: Any) -> Scalar: ...
    @property
    def type(self) -> DataType: ...
    def unique(self) -> Self: ...
    def dictionary_encode(
        self, null_encoding: NullEncoding = "mask"
    ) -> DictionaryArray: ...
    def value_counts(self) -> StructArray: ...
    @staticmethod
    def from_pandas(
        obj: ArrayConstructorInput,
        mask: Array | Iterable[bool] | NDArray[np.bool_] | None = None,
        type: DataType | str | None = None,
        safe: bool = True,
        memory_pool: MemoryPool | None = None,
    ) -> Array: ...
    @staticmethod
    def from_buffers(
        type: DataType,
        length: int,
        buffers: Collection[Buffer | None],
        null_count: int = -1,
        offset: int = 0,
        children: Collection[Array] | None = None,
    ) -> Array: ...
    @property
    def null_count(self) -> int: ...
    @property
    def nbytes(self) -> int: ...
    def get_total_buffer_size(self) -> int: ...
    def __sizeof__(self) -> int: ...
    def __iter__(self) -> Iterator[Scalar]: ...
    def to_string(
        self,
        *,
        indent: int = 2,
        top_level_indent: int = 0,
        window: int = 10,
        container_window: int = 2,
        skip_new_lines: bool = False,
        element_size_limit: int = 100,
    ) -> str: ...
    def equals(self, other: Array) -> bool: ...
    def __len__(self) -> int: ...
    def is_null(self, *, nan_is_null: bool = False) -> BooleanArray: ...
    def is_nan(self) -> BooleanArray: ...
    def is_valid(self) -> BooleanArray: ...
    @overload
    def fill_null(self, fill_value: ChunkedArray) -> ChunkedArray: ...
    @overload
    def fill_null(
        self,
        fill_value: Array
        | Scalar
        | str
        | bytes
        | NumericLiteral
        | TemporalLiteral
        | None,
    ) -> Self: ...
    @overload
    def fill_null(self, fill_value: Any) -> Self | ChunkedArray: ...
    @overload
    def __getitem__(self, key: SupportsIndex, /) -> Scalar: ...
    @overload
    def __getitem__(self, key: builtins.slice, /) -> Self: ...
    def slice(self, offset: int = 0, length: int | None = None) -> Self: ...
    @overload
    def take(self, indices: ChunkedArray) -> ChunkedArray: ...
    @overload
    def take(self, indices: NonChunkedIndices) -> Self: ...
    def drop_null(self) -> Self: ...
    @overload
    def filter(
        self,
        mask: ChunkedArray,
        *,
        null_selection_behavior: NullSelectionBehavior = "drop",
    ) -> ChunkedArray: ...
    @overload
    def filter(
        self,
        mask: NonChunkedMask,
        *,
        null_selection_behavior: NullSelectionBehavior = "drop",
    ) -> Self: ...
    def index(
        self,
        value: Any,
        start: int | None = None,
        end: int | None = None,
        *,
        memory_pool: MemoryPool | None = None,
    ) -> Int64Scalar: ...
    def sort(
        self,
        order: Order = "ascending",
        null_placement: NullPlacement = "at_end",
        **kwargs: Any,
    ) -> Self: ...
    def __array__(
        self, dtype: np.dtype[Any] | None = None, copy: bool | None = None
    ) -> NDArray[Any]: ...
    def to_numpy(
        self, zero_copy_only: bool = True, writable: bool = False
    ) -> NDArray[Any]: ...
    def to_pylist(
        self,
        *,
        maps_as_pydicts: MapsAsPydicts | None = None,
    ) -> list[Any]: ...

    tolist = to_pylist
    def to_tensor(self, *, allow_nulls: bool = False) -> Tensor: ...
    def validate(self, *, full: bool = False) -> None: ...
    @property
    def offset(self) -> int: ...
    def buffers(self) -> list[Buffer | None]: ...
    def copy_to(self, destination: MemoryManager | Device) -> Self: ...
    def _export_to_c(self, out_ptr: int, out_schema_ptr: int = 0) -> None: ...
    @staticmethod
    def _import_from_c(in_ptr: int, type: int | DataType) -> Array: ...
    def __arrow_c_array__(
        self, requested_schema: CapsuleType | None = None
    ) -> tuple[CapsuleType, CapsuleType]: ...
    @staticmethod
    def _import_from_c_capsule(
        schema_capsule: CapsuleType, array_capsule: CapsuleType
    ) -> Array: ...
    def _export_to_c_device(self, out_ptr: int, out_schema_ptr: int = 0) -> None: ...
    @staticmethod
    def _import_from_c_device(in_ptr: int, type: DataType | int) -> Array: ...
    def __arrow_c_device_array__(
        self, requested_schema: CapsuleType | None = None, **kwargs: Any
    ) -> tuple[CapsuleType, CapsuleType]: ...
    @staticmethod
    def _import_from_c_device_capsule(
        schema_capsule: CapsuleType, array_capsule: CapsuleType
    ) -> Array: ...
    @staticmethod
    def from_dlpack(
        x: object,
        /,
        *,
        device: tuple[int, int] | None = None,
        copy: bool | None = None,
    ) -> Array: ...
    def __dlpack__(
        self,
        *,
        stream: int | None = None,
        max_version: tuple[int, int] | None = None,
        dl_device: tuple[int, int] | None = None,
        copy: bool | None = None,
    ) -> CapsuleType: ...
    def __dlpack_device__(self) -> tuple[int, int]: ...
    @property
    def device_type(self) -> DeviceAllocationType: ...
    @property
    def is_cpu(self) -> bool: ...
    @property
    def statistics(self) -> ArrayStatistics | None: ...
    def __abs__(self) -> Array: ...
    def __neg__(self) -> Array: ...
    # A ChunkedArray operand gives a ChunkedArray, an Array or a number gives an
    # Array. Other operands (e.g. a list or an unknown type) may give either.
    @overload
    def __add__(self, other: ChunkedArray, /) -> ChunkedArray: ...
    @overload
    def __add__(self, other: Array | Scalar | float, /) -> Array: ...
    @overload
    def __add__(self, other: Any, /) -> ArrayOrChunkedArray: ...
    __sub__ = __add__
    __mul__ = __add__
    __truediv__ = __add__
    __and__ = __add__
    __or__ = __add__
    __xor__ = __add__
    __lshift__ = __add__
    __rshift__ = __add__
    @overload
    def __pow__(self, other: ChunkedArray, mod: None = None, /) -> ChunkedArray: ...
    @overload
    def __pow__(self, other: Array | Scalar | float, mod: None = None, /) -> Array: ...
    @overload
    def __pow__(self, other: Any, mod: None = None, /) -> ArrayOrChunkedArray: ...

class NullArray(Array): ...

class BooleanArray(Array):
    @property
    def false_count(self) -> int: ...
    @property
    def true_count(self) -> int: ...

class NumericArray(Array): ...
class IntegerArray(NumericArray): ...
class FloatingPointArray(NumericArray): ...
class Int8Array(IntegerArray): ...
class UInt8Array(IntegerArray): ...
class Int16Array(IntegerArray): ...
class UInt16Array(IntegerArray): ...
class Int32Array(IntegerArray): ...
class UInt32Array(IntegerArray): ...
class Int64Array(IntegerArray): ...
class UInt64Array(IntegerArray): ...
class Date32Array(NumericArray): ...
class Date64Array(NumericArray): ...
class TimestampArray(NumericArray): ...
class Time32Array(NumericArray): ...
class Time64Array(NumericArray): ...
class DurationArray(NumericArray): ...
class MonthIntervalArray(Array): ...
class DayTimeIntervalArray(Array): ...
class MonthDayNanoIntervalArray(Array): ...
class HalfFloatArray(FloatingPointArray): ...
class FloatArray(FloatingPointArray): ...
class DoubleArray(FloatingPointArray): ...
class FixedSizeBinaryArray(Array): ...
class Decimal32Array(FixedSizeBinaryArray): ...
class Decimal64Array(FixedSizeBinaryArray): ...
class Decimal128Array(FixedSizeBinaryArray): ...
class Decimal256Array(FixedSizeBinaryArray): ...

class BaseListArray(Array):
    def flatten(self, recursive: bool = False) -> Array: ...
    def value_parent_indices(self) -> Int64Array: ...
    def value_lengths(self) -> Int32Array | Int64Array: ...

class ListArray(BaseListArray):
    @staticmethod
    def from_arrays(
        offsets: Array | Iterable[int | None] | NDArray[Any],
        values: Array | Iterable[Any],
        type: DataType | None = None,
        pool: MemoryPool | None = None,
        mask: Array | None = None,
    ) -> ListArray: ...
    @property
    def values(self) -> Array: ...
    @property
    def offsets(self) -> Int32Array: ...
    def value_lengths(self) -> Int32Array: ...

class LargeListArray(BaseListArray):
    @staticmethod
    def from_arrays(
        offsets: Array | Iterable[int | None] | NDArray[Any],
        values: Array | Iterable[Any],
        type: DataType | None = None,
        pool: MemoryPool | None = None,
        mask: Array | None = None,
    ) -> LargeListArray: ...
    @property
    def values(self) -> Array: ...
    @property
    def offsets(self) -> Int64Array: ...
    def value_lengths(self) -> Int64Array: ...

class ListViewArray(BaseListArray):
    @staticmethod
    def from_arrays(
        offsets: Array | Iterable[int | None] | NDArray[Any],
        sizes: Array | Iterable[int | None] | NDArray[Any],
        values: Array | Iterable[Any],
        type: DataType | None = None,
        pool: MemoryPool | None = None,
        mask: Array | None = None,
    ) -> ListViewArray: ...
    @property
    def values(self) -> Array: ...
    @property
    def offsets(self) -> Int32Array: ...
    @property
    def sizes(self) -> Int32Array: ...
    def value_lengths(self) -> Int32Array: ...

class LargeListViewArray(BaseListArray):
    @staticmethod
    def from_arrays(
        offsets: Array | Iterable[int | None] | NDArray[Any],
        sizes: Array | Iterable[int | None] | NDArray[Any],
        values: Array | Iterable[Any],
        type: DataType | None = None,
        pool: MemoryPool | None = None,
        mask: Array | None = None,
    ) -> LargeListViewArray: ...
    @property
    def values(self) -> Array: ...
    @property
    def offsets(self) -> Int64Array: ...
    @property
    def sizes(self) -> Int64Array: ...
    def value_lengths(self) -> Int64Array: ...

class FixedSizeListArray(BaseListArray):
    @staticmethod
    def from_arrays(
        values: Array | Iterable[Any],
        list_size: int | None = None,
        type: DataType | None = None,
        mask: Array | None = None,
    ) -> FixedSizeListArray: ...
    @property
    def values(self) -> Array: ...
    def value_lengths(self) -> Int32Array: ...

class MapArray(ListArray):
    @staticmethod
    def from_arrays(  # type: ignore[override]
        offsets: Array | Iterable[int | None] | NDArray[Any],
        keys: Array | Iterable[Any],
        items: Array | Iterable[Any],
        type: DataType | None = None,
        pool: MemoryPool | None = None,
        mask: Array | None = None,
    ) -> MapArray: ...
    @property
    def keys(self) -> Array: ...
    @property
    def items(self) -> Array: ...

class UnionArray(Array):
    def field(self, pos: int) -> Array: ...
    @property
    def type_codes(self) -> Int8Array: ...
    @property
    def offsets(self) -> Int32Array: ...
    @staticmethod
    def from_dense(
        types: Array,
        value_offsets: Array,
        children: list[Array],
        field_names: list[str] | None = None,
        type_codes: list[int] | None = None,
    ) -> UnionArray: ...
    @staticmethod
    def from_sparse(
        types: Array,
        children: list[Array],
        field_names: list[str] | None = None,
        type_codes: list[int] | None = None,
    ) -> UnionArray: ...

class StringArray(Array):
    @staticmethod
    def from_buffers(  # type: ignore[override]
        length: int,
        value_offsets: Buffer,
        data: Buffer,
        null_bitmap: Buffer | None = None,
        null_count: int = -1,
        offset: int = 0,
    ) -> StringArray: ...

class LargeStringArray(Array):
    @staticmethod
    def from_buffers(  # type: ignore[override]
        length: int,
        value_offsets: Buffer,
        data: Buffer,
        null_bitmap: Buffer | None = None,
        null_count: int = -1,
        offset: int = 0,
    ) -> LargeStringArray: ...

class StringViewArray(Array): ...

class BinaryArray(Array):
    @property
    def total_values_length(self) -> int: ...

class LargeBinaryArray(Array):
    @property
    def total_values_length(self) -> int: ...

class BinaryViewArray(Array): ...

class DictionaryArray(Array):
    def dictionary_encode(self) -> Self: ...  # type: ignore[override]
    def dictionary_decode(self) -> Array: ...
    @property
    def indices(self) -> IntegerArray: ...
    @property
    def dictionary(self) -> Array: ...
    @staticmethod
    def from_buffers(  # type: ignore[override]
        type: DataType,
        length: int,
        buffers: Collection[Buffer | None],
        dictionary: Array,
        null_count: int = -1,
        offset: int = 0,
    ) -> DictionaryArray: ...
    @staticmethod
    def from_arrays(
        indices: Indices,
        dictionary: Array | Iterable[Any],
        mask: NDArray[Any] | pd.Series | None = None,
        ordered: bool = False,
        from_pandas: bool = False,
        safe: bool = True,
        memory_pool: MemoryPool | None = None,
    ) -> DictionaryArray: ...

class StructArray(Array):
    def field(self, index: int | str) -> Array: ...
    def flatten(self, memory_pool: MemoryPool | None = None) -> list[Array]: ...
    @staticmethod
    def from_arrays(
        arrays: Iterable[Array | Iterable[Any]],
        names: Sequence[str] | None = None,
        fields: Sequence[Field] | None = None,
        mask: Array | None = None,
        memory_pool: MemoryPool | None = None,
        type: DataType | None = None,
    ) -> StructArray: ...
    def sort(
        self,
        order: Order = "ascending",
        null_placement: NullPlacement = "at_end",
        by: str | None = None,
        **kwargs: Any,
    ) -> StructArray: ...

class RunEndEncodedArray(Array):
    @staticmethod
    def from_arrays(
        run_ends: Array | Sequence[int] | NDArray[Any],
        values: Array | Iterable[Any],
        type: DataType | None = None,
    ) -> RunEndEncodedArray: ...
    @staticmethod
    def from_buffers(  # type: ignore[override]
        type: DataType,
        length: int,
        buffers: Sequence[None],
        null_count: int = -1,
        offset: int = 0,
        children: Sequence[Array | Iterable[Any]] | None = None,
    ) -> RunEndEncodedArray: ...
    @property
    def run_ends(self) -> Int16Array | Int32Array | Int64Array: ...
    @property
    def values(self) -> Array: ...
    def find_physical_offset(self) -> int: ...
    def find_physical_length(self) -> int: ...

class ExtensionArray(Array):
    @property
    def storage(self) -> Any: ...
    @staticmethod
    def from_storage(typ: BaseExtensionType, storage: Array) -> ExtensionArray: ...

class JsonArray(ExtensionArray): ...
class UuidArray(ExtensionArray): ...

class FixedShapeTensorArray(ExtensionArray):
    def to_numpy_ndarray(self) -> NDArray[Any]: ...
    @staticmethod
    def from_numpy_ndarray(
        obj: NDArray[Any], dim_names: list[str] | tuple[str, ...] | None = None
    ) -> FixedShapeTensorArray: ...
    @staticmethod
    def from_dlpack(
        x: object,
        /,
        *,
        device: tuple[int, int] | None = None,
        copy: bool | None = None,
    ) -> FixedShapeTensorArray: ...
    @staticmethod
    def from_tensor(tensor: Tensor) -> FixedShapeTensorArray: ...

class VariableShapeTensorArray(ExtensionArray):
    @staticmethod
    def from_numpy_ndarray(
        obj: Sequence[NDArray[Any]],
        dim_names: Sequence[str] | None = None,
        permutation: Sequence[int] | None = None,
        uniform_shape: Sequence[int | None] | None = None,
    ) -> VariableShapeTensorArray: ...
    def to_numpy_ndarray_list(self) -> list[NDArray[Any] | None]: ...

class OpaqueArray(ExtensionArray): ...

class Bool8Array(ExtensionArray):
    def to_numpy(
        self, zero_copy_only: bool = ..., writable: bool = ...
    ) -> NDArray[Any]: ...
    @staticmethod
    def from_storage(storage: Array) -> Bool8Array: ...  # type: ignore[override]
    @staticmethod
    def from_numpy(obj: NDArray[Any]) -> Bool8Array: ...

def concat_arrays(
    arrays: Iterable[Array], memory_pool: MemoryPool | None = None
) -> Array: ...
def _empty_array(type: DataType) -> Array: ...

__all__ = [
    "array",
    "asarray",
    "nulls",
    "repeat",
    "infer_type",
    "ArrayStatistics",
    "_PandasConvertible",
    "Array",
    "NullArray",
    "BooleanArray",
    "NumericArray",
    "IntegerArray",
    "FloatingPointArray",
    "Int8Array",
    "UInt8Array",
    "Int16Array",
    "UInt16Array",
    "Int32Array",
    "UInt32Array",
    "Int64Array",
    "UInt64Array",
    "Date32Array",
    "Date64Array",
    "TimestampArray",
    "Time32Array",
    "Time64Array",
    "DurationArray",
    "MonthIntervalArray",
    "DayTimeIntervalArray",
    "MonthDayNanoIntervalArray",
    "HalfFloatArray",
    "FloatArray",
    "DoubleArray",
    "FixedSizeBinaryArray",
    "Decimal32Array",
    "Decimal64Array",
    "Decimal128Array",
    "Decimal256Array",
    "BaseListArray",
    "ListArray",
    "LargeListArray",
    "ListViewArray",
    "LargeListViewArray",
    "FixedSizeListArray",
    "MapArray",
    "UnionArray",
    "StringArray",
    "LargeStringArray",
    "StringViewArray",
    "BinaryArray",
    "LargeBinaryArray",
    "BinaryViewArray",
    "DictionaryArray",
    "StructArray",
    "RunEndEncodedArray",
    "ExtensionArray",
    "Bool8Array",
    "UuidArray",
    "JsonArray",
    "OpaqueArray",
    "FixedShapeTensorArray",
    "VariableShapeTensorArray",
    "concat_arrays",
    "_empty_array",
]
