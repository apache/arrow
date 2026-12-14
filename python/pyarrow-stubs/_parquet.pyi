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

from collections.abc import Iterable, Iterator, Sequence
from typing import Any, ClassVar, Literal, NotRequired, TypeAlias, TypedDict

from ._stubs_typing import KeyValueMetadataInput, Order, Sink, Source
from .lib import (
    ChunkedArray,
    DataType,
    LargeListType,
    ListType,
    MemoryPool,
    NativeFile,
    RecordBatch,
    Schema,
    Table,
    _Weakrefable,
)

_PhysicalType: TypeAlias = Literal[
    "BOOLEAN",
    "INT32",
    "INT64",
    "INT96",
    "FLOAT",
    "DOUBLE",
    "BYTE_ARRAY",
    "FIXED_LEN_BYTE_ARRAY",
    "UNKNOWN",
]
_LogicTypeName: TypeAlias = Literal[
    "UNDEFINED",
    "STRING",
    "MAP",
    "LIST",
    "ENUM",
    "DECIMAL",
    "DATE",
    "TIME",
    "TIMESTAMP",
    "INT",
    "FLOAT16",
    "JSON",
    "BSON",
    "UUID",
    "GEOMETRY",
    "GEOGRAPHY",
    "NONE",
    "UNKNOWN",
]
_ConvertedType: TypeAlias = Literal[
    "NONE",
    "UTF8",
    "MAP",
    "MAP_KEY_VALUE",
    "LIST",
    "ENUM",
    "DECIMAL",
    "DATE",
    "TIME_MILLIS",
    "TIME_MICROS",
    "TIMESTAMP_MILLIS",
    "TIMESTAMP_MICROS",
    "UINT_8",
    "UINT_16",
    "UINT_32",
    "UINT_64",
    "INT_8",
    "INT_16",
    "INT_32",
    "INT_64",
    "JSON",
    "BSON",
    "INTERVAL",
    "UNKNOWN",
]
_Encoding: TypeAlias = Literal[
    "PLAIN",
    "PLAIN_DICTIONARY",
    "RLE",
    "BIT_PACKED",
    "DELTA_BINARY_PACKED",
    "DELTA_LENGTH_BYTE_ARRAY",
    "DELTA_BYTE_ARRAY",
    "RLE_DICTIONARY",
    "BYTE_STREAM_SPLIT",
    "UNKNOWN",
]
_WriterEncoding: TypeAlias = Literal[
    "PLAIN",
    "BIT_PACKED",
    "RLE",
    "BYTE_STREAM_SPLIT",
    "DELTA_BINARY_PACKED",
    "DELTA_LENGTH_BYTE_ARRAY",
    "DELTA_BYTE_ARRAY",
]
_Compression: TypeAlias = Literal[
    "UNCOMPRESSED",
    "SNAPPY",
    "GZIP",
    "LZO",
    "BROTLI",
    "LZ4",
    "ZSTD",
    "UNKNOWN",
]
_WriterCompression: TypeAlias = Literal[
    "none",
    "snappy",
    "gzip",
    "brotli",
    "lz4",
    "lz4_raw",
    "zstd",
    "NONE",
    "SNAPPY",
    "GZIP",
    "BROTLI",
    "LZ4",
    "LZ4_RAW",
    "ZSTD",
]

class _BloomFilterColumnOptions(TypedDict, total=False):
    ndv: int
    fpp: float

class _ContentDefinedChunkingOptions(TypedDict):
    min_chunk_size: int
    max_chunk_size: int
    norm_level: NotRequired[int]

_BloomFilterOptions: TypeAlias = (
    dict[str, bool]
    | dict[str, _BloomFilterColumnOptions]
    | dict[str, bool | _BloomFilterColumnOptions]
)

class _Statistics(TypedDict):
    has_min_max: bool
    min: Any
    max: Any
    null_count: int | None
    distinct_count: int | None
    num_values: int
    physical_type: _PhysicalType

class Statistics(_Weakrefable):
    def to_dict(self) -> _Statistics: ...
    def equals(self, other: Statistics) -> bool: ...
    __hash__: ClassVar[None]  # type: ignore[assignment]
    @property
    def has_min_max(self) -> bool: ...
    @property
    def has_null_count(self) -> bool: ...
    @property
    def has_distinct_count(self) -> bool: ...
    @property
    def min_raw(self) -> bool | int | float | bytes | None: ...
    @property
    def max_raw(self) -> bool | int | float | bytes | None: ...
    @property
    def min(self) -> Any: ...
    @property
    def max(self) -> Any: ...
    @property
    def null_count(self) -> int | None: ...
    @property
    def distinct_count(self) -> int | None: ...
    @property
    def num_values(self) -> int: ...
    @property
    def physical_type(self) -> _PhysicalType: ...
    @property
    def logical_type(self) -> ParquetLogicalType: ...
    @property
    def converted_type(self) -> _ConvertedType: ...

class GeoStatistics(_Weakrefable):
    def to_dict(self) -> dict[str, Any]: ...
    @property
    def geospatial_types(self) -> list[int] | None: ...
    @property
    def xmin(self) -> float | None: ...
    @property
    def xmax(self) -> float | None: ...
    @property
    def ymin(self) -> float | None: ...
    @property
    def ymax(self) -> float | None: ...
    @property
    def zmin(self) -> float | None: ...
    @property
    def zmax(self) -> float | None: ...
    @property
    def mmin(self) -> float | None: ...
    @property
    def mmax(self) -> float | None: ...

class ParquetLogicalType(_Weakrefable):
    def to_json(self) -> str: ...
    @property
    def type(self) -> _LogicTypeName: ...

class _ColumnChunkMetaData(TypedDict):
    file_offset: int
    file_path: str
    physical_type: _PhysicalType
    num_values: int
    path_in_schema: str
    is_stats_set: bool
    statistics: _Statistics | None
    geo_statistics: dict[str, Any] | None
    compression: _Compression
    encodings: tuple[_Encoding, ...]
    has_dictionary_page: bool
    dictionary_page_offset: int | None
    data_page_offset: int
    total_compressed_size: int
    total_uncompressed_size: int
    bloom_filter_offset: int | None
    bloom_filter_length: int | None

class ColumnChunkMetaData(_Weakrefable):
    def to_dict(self) -> _ColumnChunkMetaData: ...
    def equals(self, other: ColumnChunkMetaData) -> bool: ...
    __hash__: ClassVar[None]  # type: ignore[assignment]
    @property
    def file_offset(self) -> int: ...
    @property
    def file_path(self) -> str: ...
    @property
    def physical_type(self) -> _PhysicalType: ...
    @property
    def num_values(self) -> int: ...
    @property
    def path_in_schema(self) -> str: ...
    @property
    def is_stats_set(self) -> bool: ...
    @property
    def statistics(self) -> Statistics | None: ...
    @property
    def is_geo_stats_set(self) -> bool: ...
    @property
    def geo_statistics(self) -> GeoStatistics | None: ...
    @property
    def compression(self) -> _Compression: ...
    @property
    def encodings(self) -> tuple[_Encoding, ...]: ...
    @property
    def has_dictionary_page(self) -> bool: ...
    @property
    def dictionary_page_offset(self) -> int | None: ...
    @property
    def data_page_offset(self) -> int: ...
    @property
    def has_index_page(self) -> bool: ...
    @property
    def index_page_offset(self) -> int: ...
    @property
    def total_compressed_size(self) -> int: ...
    @property
    def total_uncompressed_size(self) -> int: ...
    @property
    def bloom_filter_offset(self) -> int | None: ...
    @property
    def bloom_filter_length(self) -> int | None: ...
    @property
    def has_offset_index(self) -> bool: ...
    @property
    def has_column_index(self) -> bool: ...
    @property
    def metadata(self) -> dict[bytes, bytes] | None: ...

class _SortingColumn(TypedDict):
    column_index: int
    descending: bool
    nulls_first: bool

class SortingColumn:
    def __init__(
        self, column_index: int, descending: bool = False, nulls_first: bool = False
    ) -> None: ...
    @classmethod
    def from_ordering(
        cls,
        schema: Schema,
        sort_keys: Sequence[str]
        | Sequence[tuple[str, Order]]
        | Sequence[str | tuple[str, Order]],
        null_placement: Literal["at_start", "at_end"] = "at_end",
    ) -> tuple[SortingColumn, ...]: ...
    @staticmethod
    def to_ordering(
        schema: Schema, sorting_columns: tuple[SortingColumn, ...] | list[SortingColumn]
    ) -> tuple[Sequence[tuple[str, Order]], Literal["at_start", "at_end"]]: ...
    @property
    def column_index(self) -> int: ...
    @property
    def descending(self) -> bool: ...
    @property
    def nulls_first(self) -> bool: ...
    def to_dict(self) -> _SortingColumn: ...

class _RowGroupMetaData(TypedDict):
    num_columns: int
    num_rows: int
    total_byte_size: int
    columns: list[_ColumnChunkMetaData]
    sorting_columns: list[_SortingColumn]

class RowGroupMetaData(_Weakrefable):
    def equals(self, other: RowGroupMetaData) -> bool: ...
    __hash__: ClassVar[None]  # type: ignore[assignment]
    def column(self, i: int) -> ColumnChunkMetaData: ...
    def to_dict(self) -> _RowGroupMetaData: ...
    @property
    def num_columns(self) -> int: ...
    @property
    def num_rows(self) -> int: ...
    @property
    def total_byte_size(self) -> int: ...
    @property
    def sorting_columns(self) -> tuple[SortingColumn, ...]: ...

class _FileMetaData(TypedDict):
    created_by: str
    num_columns: int
    num_rows: int
    num_row_groups: int
    format_version: str
    serialized_size: int
    row_groups: list[_RowGroupMetaData]

class FileMetaData(_Weakrefable):
    def to_dict(self) -> _FileMetaData: ...
    def equals(self, other: FileMetaData) -> bool: ...
    @property
    def schema(self) -> ParquetSchema: ...
    @property
    def serialized_size(self) -> int: ...
    @property
    def num_columns(self) -> int: ...
    @property
    def num_rows(self) -> int: ...
    @property
    def num_row_groups(self) -> int: ...
    @property
    def format_version(self) -> str: ...
    @property
    def created_by(self) -> str: ...
    @property
    def metadata(self) -> dict[bytes, bytes] | None: ...
    def row_group(self, i: int) -> RowGroupMetaData: ...
    def set_file_path(self, path: str) -> None: ...
    def append_row_groups(self, other: FileMetaData) -> None: ...
    def write_metadata_file(self, where: Sink) -> None: ...

class ParquetSchema(_Weakrefable):
    def __init__(self, container: FileMetaData) -> None: ...
    def __getitem__(self, i: int, /) -> ColumnSchema: ...
    def __len__(self) -> int: ...
    @property
    def names(self) -> list[str]: ...
    def to_arrow_schema(self) -> Schema: ...
    def equals(self, other: ParquetSchema) -> bool: ...
    def column(self, i: int) -> ColumnSchema: ...

class ColumnSchema(_Weakrefable):
    def __init__(self, schema: ParquetSchema, index: int) -> None: ...
    def equals(self, other: ColumnSchema) -> bool: ...
    __hash__: ClassVar[None]  # type: ignore[assignment]
    @property
    def name(self) -> str: ...
    @property
    def path(self) -> str: ...
    @property
    def max_definition_level(self) -> int: ...
    @property
    def max_repetition_level(self) -> int: ...
    @property
    def physical_type(self) -> _PhysicalType: ...
    @property
    def logical_type(self) -> ParquetLogicalType: ...
    @property
    def converted_type(self) -> _ConvertedType: ...
    @property
    def length(self) -> int: ...
    @property
    def precision(self) -> int: ...
    @property
    def scale(self) -> int: ...

class ParquetReader(_Weakrefable):
    def __init__(self, memory_pool: MemoryPool | None = None) -> None: ...
    def open(
        self,
        source: Source | NativeFile,
        *,
        use_memory_map: bool = False,
        read_dictionary: Iterable[int | str] | None = None,
        metadata: FileMetaData | None = None,
        binary_type: DataType | None = None,
        list_type: type[ListType | LargeListType] | None = None,
        buffer_size: int = 0,
        pre_buffer: bool = True,
        coerce_int96_timestamp_unit: str | None = None,
        decryption_properties: FileDecryptionProperties | None = None,
        thrift_string_size_limit: int | None = None,
        thrift_container_size_limit: int | None = None,
        schema_depth_limit: int | None = None,
        page_checksum_verification: bool = False,
        arrow_extensions_enabled: bool = False,
    ) -> None: ...
    @property
    def column_paths(self) -> list[list[str]]: ...
    @property
    def metadata(self) -> FileMetaData: ...
    @property
    def schema_arrow(self) -> Schema: ...
    @property
    def num_row_groups(self) -> int: ...
    def set_use_threads(self, use_threads: bool) -> None: ...
    def set_batch_size(self, batch_size: int) -> None: ...
    def iter_batches(
        self,
        batch_size: int,
        row_groups: Iterable[int],
        column_indices: Iterable[int] | None = None,
        use_threads: bool = True,
    ) -> Iterator[RecordBatch]: ...
    def read_row_group(
        self,
        i: int,
        column_indices: Iterable[int] | None = None,
        use_threads: bool = True,
    ) -> Table: ...
    def read_row_groups(
        self,
        row_groups: Iterable[int],
        column_indices: Iterable[int] | None = None,
        use_threads: bool = True,
    ) -> Table: ...
    def read_all(
        self, column_indices: Iterable[int] | None = None, use_threads: bool = True
    ) -> Table: ...
    def scan_contents(
        self,
        column_indices: Iterable[int] | None = None,
        batch_size: int = 65536,
    ) -> int: ...
    def column_name_idx(self, column_name: str) -> int: ...
    def read_column(self, column_index: int) -> ChunkedArray: ...
    def close(self) -> None: ...
    @property
    def closed(self) -> bool: ...

class ParquetWriter(_Weakrefable):
    def __init__(
        self,
        where: Sink,
        schema: Schema,
        use_dictionary: bool | Iterable[str] | None = None,
        compression: _WriterCompression | dict[str, _WriterCompression] | None = None,
        version: Literal["1.0", "2.4", "2.6"] | None = None,
        write_statistics: bool | Iterable[str] | None = None,
        memory_pool: MemoryPool | None = None,
        use_deprecated_int96_timestamps: bool = False,
        coerce_timestamps: Literal["ms", "us"] | None = None,
        data_page_size: int | None = None,
        max_rows_per_page: int | None = None,
        allow_truncated_timestamps: bool = False,
        compression_level: int | dict[str, int] | None = None,
        use_byte_stream_split: bool | Iterable[str] = False,
        column_encoding: _WriterEncoding | dict[str, _WriterEncoding] | None = None,
        writer_engine_version: Literal["V1", "V2"] = ...,
        data_page_version: Literal["1.0", "2.0"] | None = None,
        use_compliant_nested_type: bool = True,
        encryption_properties: FileEncryptionProperties | None = None,
        write_batch_size: int | None = None,
        dictionary_pagesize_limit: int | None = None,
        store_schema: bool = True,
        write_page_index: bool = False,
        write_page_checksum: bool = False,
        sorting_columns: Sequence[SortingColumn] | None = None,
        store_decimal_as_integer: bool = False,
        use_content_defined_chunking: bool | _ContentDefinedChunkingOptions = False,
        write_time_adjusted_to_utc: bool = False,
        bloom_filter_options: _BloomFilterOptions | None = None,
        min_compression_savings: float = 0.01,
    ) -> None: ...
    def close(self) -> None: ...
    def write_table(self, table: Table, row_group_size: int | None = None) -> None: ...
    def add_key_value_metadata(
        self, key_value_metadata: KeyValueMetadataInput
    ) -> None: ...
    @property
    def metadata(self) -> FileMetaData: ...

class FileEncryptionProperties: ...
class FileDecryptionProperties: ...
