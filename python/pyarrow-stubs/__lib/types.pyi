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

import datetime
from collections.abc import Iterable, Iterator, Mapping, Sequence
from typing import Any, ClassVar, Literal, Self, TypeAlias, overload

import numpy as np
import pandas as pd
from numpy.typing import DTypeLike
from pyarrow._stubs_typing import (
    BinaryType,
    BinaryViewType,
    BoolType,
    Date32Type,
    Date64Type,
    DayTimeIntervalType,
    Float16Type,
    Float32Type,
    Float64Type,
    Int8Type,
    Int16Type,
    Int32Type,
    Int64Type,
    IntegerType,
    LargeBinaryType,
    LargeStringType,
    MonthDayNanoIntervalType,
    MonthIntervalType,
    NullType,
    StringType,
    StringViewType,
    SupportsArrowSchema,
    TimeUnit,
    UInt8Type,
    UInt16Type,
    UInt32Type,
    UInt64Type,
)
from pyarrow.lib import (
    Array,
    Buffer,
    ChunkedArray,
    ExtensionArray,
    ExtensionScalar,
    MemoryPool,
    Table,
)
from typing_extensions import CapsuleType

class _Weakrefable: ...
class _Metadata(_Weakrefable): ...

class DataType(_Weakrefable):
    def field(self, i: int) -> Field: ...
    @property
    def id(self) -> int: ...
    @property
    def bit_width(self) -> int: ...
    @property
    def byte_width(self) -> int: ...
    @property
    def num_fields(self) -> int: ...
    @property
    def num_buffers(self) -> int: ...
    @property
    def has_variadic_buffers(self) -> bool: ...
    def equals(
        self, other: DataType | str, *, check_metadata: bool = False
    ) -> bool: ...
    def to_pandas_dtype(self) -> _PandasDtype: ...
    def _export_to_c(self, out_ptr: int) -> None: ...
    @staticmethod
    def _import_from_c(in_ptr: int) -> DataType: ...
    def __arrow_c_schema__(self) -> CapsuleType: ...
    @staticmethod
    def _import_from_c_capsule(schema: CapsuleType) -> DataType: ...

_PandasDtype: TypeAlias = (
    type[np.generic] | np.dtype[Any] | pd.api.extensions.ExtensionDtype
)

_Time32Unit: TypeAlias = Literal["s", "ms"]
_Time64Unit: TypeAlias = Literal["us", "ns"]

class TimestampType(DataType):
    @property
    def unit(self) -> TimeUnit: ...
    @property
    def tz(self) -> str | None: ...

class Time32Type(DataType):
    @property
    def unit(self) -> _Time32Unit: ...

class Time64Type(DataType):
    @property
    def unit(self) -> _Time64Unit: ...

class DurationType(DataType):
    @property
    def unit(self) -> TimeUnit: ...

class FixedSizeBinaryType(DataType): ...

class Decimal32Type(FixedSizeBinaryType):
    @property
    def precision(self) -> int: ...
    @property
    def scale(self) -> int: ...

class Decimal64Type(FixedSizeBinaryType):
    @property
    def precision(self) -> int: ...
    @property
    def scale(self) -> int: ...

class Decimal128Type(FixedSizeBinaryType):
    @property
    def precision(self) -> int: ...
    @property
    def scale(self) -> int: ...

class Decimal256Type(FixedSizeBinaryType):
    @property
    def precision(self) -> int: ...
    @property
    def scale(self) -> int: ...

class ListType(DataType):
    @property
    def value_field(self) -> Field: ...
    @property
    def value_type(self) -> DataType: ...

class LargeListType(DataType):
    @property
    def value_field(self) -> Field: ...
    @property
    def value_type(self) -> DataType: ...

class ListViewType(DataType):
    @property
    def value_field(self) -> Field: ...
    @property
    def value_type(self) -> DataType: ...

class LargeListViewType(DataType):
    @property
    def value_field(self) -> Field: ...
    @property
    def value_type(self) -> DataType: ...

class FixedSizeListType(DataType):
    @property
    def value_field(self) -> Field: ...
    @property
    def value_type(self) -> DataType: ...
    @property
    def list_size(self) -> int: ...

class DictionaryMemo(_Weakrefable): ...

class DictionaryType(DataType):
    @property
    def ordered(self) -> bool: ...
    @property
    def index_type(self) -> IntegerType: ...
    @property
    def value_type(self) -> DataType: ...

class MapType(DataType):
    @property
    def key_field(self) -> Field: ...
    @property
    def key_type(self) -> DataType: ...
    @property
    def item_field(self) -> Field: ...
    @property
    def item_type(self) -> DataType: ...
    @property
    def keys_sorted(self) -> bool: ...

class StructType(DataType):
    def get_field_index(self, name: str | bytes) -> int: ...
    def field(self, i: int | str | bytes) -> Field: ...
    def get_all_field_indices(self, name: str | bytes) -> list[int]: ...
    def __len__(self) -> int: ...
    def __iter__(self) -> Iterator[Field]: ...

    __getitem__ = field
    @property
    def names(self) -> list[str]: ...
    @property
    def fields(self) -> list[Field]: ...

class UnionType(DataType):
    @property
    def mode(self) -> Literal["sparse", "dense"]: ...
    @property
    def type_codes(self) -> list[int]: ...
    def __len__(self) -> int: ...
    def __iter__(self) -> Iterator[Field]: ...
    def field(self, i: int) -> Field: ...

    __getitem__ = field

class SparseUnionType(UnionType):
    @property
    def mode(self) -> Literal["sparse"]: ...

class DenseUnionType(UnionType):
    @property
    def mode(self) -> Literal["dense"]: ...

_RunEndType: TypeAlias = Int16Type | Int32Type | Int64Type

class RunEndEncodedType(DataType):
    @property
    def run_end_type(self) -> _RunEndType: ...
    @property
    def value_type(self) -> DataType: ...

class BaseExtensionType(DataType):
    def __arrow_ext_class__(self) -> type[ExtensionArray]: ...
    def __arrow_ext_scalar_class__(self) -> type[ExtensionScalar]: ...
    @property
    def extension_name(self) -> str: ...
    @property
    def storage_type(self) -> DataType: ...
    def wrap_array(
        self, storage: Array | ChunkedArray
    ) -> ExtensionArray | ChunkedArray: ...

class ExtensionType(BaseExtensionType):
    def __init__(self, storage_type: DataType, extension_name: str) -> None: ...
    def __arrow_ext_serialize__(self) -> bytes: ...
    @classmethod
    def __arrow_ext_deserialize__(
        cls, storage_type: DataType, serialized: bytes
    ) -> Self: ...
    __hash__: ClassVar[None]  # type: ignore[assignment]

class FixedShapeTensorType(BaseExtensionType):
    @property
    def value_type(self) -> DataType: ...
    @property
    def shape(self) -> list[int]: ...
    @property
    def dim_names(self) -> list[str] | None: ...
    @property
    def permutation(self) -> list[int] | None: ...

class VariableShapeTensorType(BaseExtensionType):
    @property
    def value_type(self) -> DataType: ...
    @property
    def ndim(self) -> int: ...
    @property
    def dim_names(self) -> list[str] | None: ...
    @property
    def permutation(self) -> list[int] | None: ...
    @property
    def uniform_shape(self) -> list[int | None] | None: ...

class Bool8Type(BaseExtensionType): ...
class UuidType(BaseExtensionType): ...
class JsonType(BaseExtensionType): ...

class OpaqueType(BaseExtensionType):
    @property
    def type_name(self) -> str: ...
    @property
    def vendor_name(self) -> str: ...

class UnknownExtensionType(ExtensionType):
    def __init__(self, storage_type: DataType, serialized: bytes) -> None: ...

def register_extension_type(ext_type: BaseExtensionType) -> None: ...
def unregister_extension_type(type_name: str) -> None: ...

_FieldName: TypeAlias = str | bytes
_StrOrBytes: TypeAlias = str | bytes
_MetadataMapping: TypeAlias = (
    Mapping[bytes, bytes]
    | Mapping[str, str]
    | Mapping[bytes, str]
    | Mapping[str, bytes]
)
_MetadataIterable: TypeAlias = Iterable[tuple[_StrOrBytes, _StrOrBytes]]
_KeyValueMetadataInput: TypeAlias = _MetadataMapping | _MetadataIterable
_DataTypeAlias: TypeAlias = Literal[
    "null",
    "bool",
    "boolean",
    "i1",
    "int8",
    "i2",
    "int16",
    "i4",
    "int32",
    "i8",
    "int64",
    "u1",
    "uint8",
    "u2",
    "uint16",
    "u4",
    "uint32",
    "u8",
    "uint64",
    "f2",
    "halffloat",
    "float16",
    "f4",
    "float",
    "float32",
    "f8",
    "double",
    "float64",
    "string",
    "str",
    "utf8",
    "binary",
    "large_string",
    "large_str",
    "large_utf8",
    "large_binary",
    "binary_view",
    "string_view",
    "date32",
    "date64",
    "date32[day]",
    "date64[ms]",
    "time32[s]",
    "time32[ms]",
    "time64[us]",
    "time64[ns]",
    "timestamp[s]",
    "timestamp[ms]",
    "timestamp[us]",
    "timestamp[ns]",
    "duration[s]",
    "duration[ms]",
    "duration[us]",
    "duration[ns]",
    "month_interval",
    "day_time_interval",
    "month_day_nano_interval",
]
_DataTypeAliasInput: TypeAlias = _DataTypeAlias | str
_DataTypeLike: TypeAlias = DataType | _DataTypeAliasInput

class KeyValueMetadata(_Metadata, Mapping[bytes, bytes]):
    def __init__(
        self,
        __arg0__: _KeyValueMetadataInput | KeyValueMetadata | None = None,
        **kwargs: str | bytes,
    ) -> None: ...
    __hash__: ClassVar[None]  # type: ignore[assignment]
    def equals(self, other: KeyValueMetadata) -> bool: ...
    def __len__(self) -> int: ...
    def __contains__(self, key: object, /) -> bool: ...
    def __getitem__(self, key: str | bytes, /) -> bytes: ...
    def __iter__(self) -> Iterator[bytes]: ...
    def key(self, i: int) -> bytes: ...
    def value(self, i: int) -> bytes: ...
    # The runtime yields generators instead of Mapping views
    def keys(self) -> Iterator[bytes]: ...  # type: ignore[override]  # ty: ignore[incompatible-method-override]  # noqa: E501
    def values(self) -> Iterator[bytes]: ...  # type: ignore[override]  # ty: ignore[incompatible-method-override]  # noqa: E501
    def items(self) -> Iterator[tuple[bytes, bytes]]: ...  # type: ignore[override]  # ty: ignore[incompatible-method-override]  # noqa: E501
    def get_all(self, key: str | bytes) -> list[bytes]: ...
    def to_dict(self) -> dict[bytes, bytes]: ...

class Field(_Weakrefable):
    def equals(self, other: Field, check_metadata: bool = False) -> bool: ...
    @property
    def nullable(self) -> bool: ...
    @property
    def name(self) -> str: ...
    @property
    def metadata(self) -> dict[bytes, bytes] | None: ...
    @property
    def type(self) -> DataType: ...
    def with_metadata(
        self,
        metadata: _KeyValueMetadataInput | KeyValueMetadata | None,
    ) -> Field: ...
    def remove_metadata(self) -> Field: ...
    def with_type(self, new_type: DataType) -> Field: ...
    def with_name(self, name: str | bytes) -> Field: ...
    def with_nullable(self, nullable: bool) -> Field: ...
    def flatten(self) -> list[Field]: ...
    def _export_to_c(self, out_ptr: int) -> None: ...
    @staticmethod
    def _import_from_c(in_ptr: int) -> Field: ...
    def __arrow_c_schema__(self) -> CapsuleType: ...
    @staticmethod
    def _import_from_c_capsule(schema: CapsuleType) -> Field: ...

_FieldTuple: TypeAlias = (
    tuple[_FieldName, _DataTypeLike]
    | tuple[_FieldName, _DataTypeLike, bool | None]
    | tuple[
        _FieldName,
        _DataTypeLike,
        bool | None,
        _KeyValueMetadataInput | KeyValueMetadata | None,
    ]
)
_StructFieldsInput: TypeAlias = (
    Iterable[Field | _FieldTuple] | Mapping[_FieldName, _DataTypeLike]
)
_SchemaFieldsInput: TypeAlias = _StructFieldsInput

class Schema(_Weakrefable):
    def __len__(self) -> int: ...
    def __getitem__(self, key: int, /) -> Field: ...

    _field = __getitem__
    def __iter__(self) -> Iterator[Field]: ...
    def __sizeof__(self) -> int: ...
    @property
    def pandas_metadata(self) -> dict[str, Any] | None: ...
    @property
    def names(self) -> list[str]: ...
    @property
    def types(self) -> list[DataType]: ...
    @property
    def metadata(self) -> dict[bytes, bytes] | None: ...
    def empty_table(self) -> Table: ...
    def equals(self, other: Schema, check_metadata: bool = False) -> bool: ...
    @classmethod
    def from_pandas(
        cls, df: pd.DataFrame, preserve_index: bool | None = None
    ) -> Schema: ...
    def field(self, i: int | str | bytes) -> Field: ...
    def get_field_index(self, name: str | bytes) -> int: ...
    def get_all_field_indices(self, name: str | bytes) -> list[int]: ...
    def append(self, field: Field) -> Schema: ...
    def insert(self, i: int, field: Field) -> Schema: ...
    def remove(self, i: int) -> Schema: ...
    def set(self, i: int, field: Field) -> Schema: ...
    def with_metadata(
        self, metadata: _KeyValueMetadataInput | KeyValueMetadata | None
    ) -> Schema: ...
    def serialize(self, memory_pool: MemoryPool | None = None) -> Buffer: ...
    def remove_metadata(self) -> Schema: ...
    def to_string(
        self,
        truncate_metadata: bool = True,
        show_field_metadata: bool = True,
        show_schema_metadata: bool = True,
        element_size_limit: int = 100,
    ) -> str: ...
    def _export_to_c(self, out_ptr: int) -> None: ...
    @staticmethod
    def _import_from_c(in_ptr: int) -> Schema: ...
    def __arrow_c_schema__(self) -> CapsuleType: ...
    @staticmethod
    def _import_from_c_capsule(schema: CapsuleType) -> Schema: ...

def unify_schemas(
    schemas: Iterable[Schema],
    *,
    promote_options: Literal["default", "permissive"] = "default",
) -> Schema: ...
@overload
def field(
    name: SupportsArrowSchema,
    type: None = None,
    nullable: bool | None = None,
    metadata: _KeyValueMetadataInput | KeyValueMetadata | None = None,
) -> Field: ...
@overload
def field(
    name: _FieldName,
    type: _DataTypeLike,
    nullable: bool | None = None,
    metadata: _KeyValueMetadataInput | KeyValueMetadata | None = None,
) -> Field: ...
def null() -> NullType: ...
def bool_() -> BoolType: ...
def uint8() -> UInt8Type: ...
def int8() -> Int8Type: ...
def uint16() -> UInt16Type: ...
def int16() -> Int16Type: ...
def uint32() -> UInt32Type: ...
def int32() -> Int32Type: ...
def int64() -> Int64Type: ...
def uint64() -> UInt64Type: ...
def timestamp(
    unit: TimeUnit | str, tz: str | bytes | datetime.tzinfo | None = None
) -> TimestampType: ...
def time32(unit: _Time32Unit | str) -> Time32Type: ...
def time64(unit: _Time64Unit | str) -> Time64Type: ...
def duration(unit: TimeUnit | str) -> DurationType: ...
def month_interval() -> MonthIntervalType: ...
def day_time_interval() -> DayTimeIntervalType: ...
def month_day_nano_interval() -> MonthDayNanoIntervalType: ...
def date32() -> Date32Type: ...
def date64() -> Date64Type: ...
def float16() -> Float16Type: ...
def float32() -> Float32Type: ...
def float64() -> Float64Type: ...
def decimal32(precision: int, scale: int = 0) -> Decimal32Type: ...
def decimal64(precision: int, scale: int = 0) -> Decimal64Type: ...
def decimal128(precision: int, scale: int = 0) -> Decimal128Type: ...
def decimal256(precision: int, scale: int = 0) -> Decimal256Type: ...
def string() -> StringType: ...

utf8 = string

def binary(
    length: Literal[-1] | int = ...,
) -> BinaryType | FixedSizeBinaryType: ...
def large_binary() -> LargeBinaryType: ...
def large_string() -> LargeStringType: ...

large_utf8 = large_string

def binary_view() -> BinaryViewType: ...
def string_view() -> StringViewType: ...
@overload
def list_(value_type: DataType | Field, list_size: Literal[-1] = -1) -> ListType: ...
@overload
def list_(
    value_type: DataType | Field, list_size: int
) -> ListType | FixedSizeListType: ...
def large_list(value_type: DataType | Field) -> LargeListType: ...
def list_view(value_type: DataType | Field) -> ListViewType: ...
def large_list_view(value_type: DataType | Field) -> LargeListViewType: ...
def map_(
    key_type: _DataTypeLike | Field,
    item_type: _DataTypeLike | Field,
    keys_sorted: bool = False,
) -> MapType: ...
def dictionary(
    index_type: _DataTypeLike,
    value_type: _DataTypeLike,
    ordered: bool = False,
) -> DictionaryType: ...
def struct(
    fields: _StructFieldsInput,
) -> StructType: ...
def sparse_union(
    child_fields: Iterable[Field], type_codes: Sequence[int] | None = None
) -> SparseUnionType: ...
def dense_union(
    child_fields: Iterable[Field], type_codes: Sequence[int] | None = None
) -> DenseUnionType: ...
def union(
    child_fields: Iterable[Field],
    mode: Literal["sparse", "dense"] | int,
    type_codes: Sequence[int] | None = None,
) -> SparseUnionType | DenseUnionType: ...
def run_end_encoded(
    run_end_type: _DataTypeLike,
    value_type: _DataTypeLike,
) -> RunEndEncodedType: ...
def json_(storage_type: DataType = ...) -> JsonType: ...
def uuid() -> UuidType: ...
def fixed_shape_tensor(
    value_type: DataType,
    shape: Sequence[int],
    dim_names: Sequence[str] | None = None,
    permutation: Sequence[int] | None = None,
) -> FixedShapeTensorType: ...
def variable_shape_tensor(
    value_type: DataType,
    ndim: int,
    dim_names: Sequence[str] | None = None,
    permutation: Sequence[int] | None = None,
    uniform_shape: Sequence[int | None] | None = None,
) -> VariableShapeTensorType: ...
def bool8() -> Bool8Type: ...
def opaque(storage_type: DataType, type_name: str, vendor_name: str) -> OpaqueType: ...
def type_for_alias(name: str) -> DataType: ...
def schema(
    fields: SupportsArrowSchema | _SchemaFieldsInput,
    metadata: _KeyValueMetadataInput | KeyValueMetadata | None = None,
) -> Schema: ...
def from_numpy_dtype(dtype: DTypeLike) -> DataType: ...

__all__ = [
    "_Weakrefable",
    "_Metadata",
    "DataType",
    "TimestampType",
    "Time32Type",
    "Time64Type",
    "DurationType",
    "FixedSizeBinaryType",
    "Decimal32Type",
    "Decimal64Type",
    "Decimal128Type",
    "Decimal256Type",
    "ListType",
    "LargeListType",
    "ListViewType",
    "LargeListViewType",
    "FixedSizeListType",
    "DictionaryMemo",
    "DictionaryType",
    "MapType",
    "StructType",
    "UnionType",
    "SparseUnionType",
    "DenseUnionType",
    "RunEndEncodedType",
    "BaseExtensionType",
    "ExtensionType",
    "FixedShapeTensorType",
    "VariableShapeTensorType",
    "Bool8Type",
    "UuidType",
    "JsonType",
    "OpaqueType",
    "UnknownExtensionType",
    "register_extension_type",
    "unregister_extension_type",
    "KeyValueMetadata",
    "Field",
    "Schema",
    "unify_schemas",
    "field",
    "null",
    "bool_",
    "uint8",
    "int8",
    "uint16",
    "int16",
    "uint32",
    "int32",
    "int64",
    "uint64",
    "timestamp",
    "time32",
    "time64",
    "duration",
    "month_interval",
    "day_time_interval",
    "month_day_nano_interval",
    "date32",
    "date64",
    "float16",
    "float32",
    "float64",
    "decimal32",
    "decimal64",
    "decimal128",
    "decimal256",
    "string",
    "utf8",
    "binary",
    "large_binary",
    "large_string",
    "large_utf8",
    "binary_view",
    "string_view",
    "list_",
    "large_list",
    "list_view",
    "large_list_view",
    "map_",
    "dictionary",
    "struct",
    "sparse_union",
    "dense_union",
    "union",
    "run_end_encoded",
    "json_",
    "uuid",
    "fixed_shape_tensor",
    "variable_shape_tensor",
    "bool8",
    "opaque",
    "type_for_alias",
    "schema",
    "from_numpy_dtype",
]
