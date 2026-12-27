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

from collections.abc import Iterable
from typing import Any, ClassVar, TypedDict

from pyarrow._compute import Expression
from pyarrow._dataset import (
    DatasetFactory,
    FileFormat,
    FileFragment,
    FileWriteOptions,
    FragmentScanOptions,
    Partitioning,
    PartitioningFactory,
)
from pyarrow._dataset_parquet_encryption import ParquetDecryptionConfig
from pyarrow._fs import FileSystem
from pyarrow._parquet import FileDecryptionProperties, FileMetaData, RowGroupMetaData
from pyarrow._stubs_typing import Source
from pyarrow.lib import (
    CacheOptions,
    DataType,
    LargeListType,
    ListType,
    NativeFile,
    Schema,
    _Weakrefable,
)

parquet_encryption_enabled: bool

class ParquetFileFormat(FileFormat):
    def __init__(
        self,
        read_options: ParquetReadOptions | dict[str, Any] | None = None,
        default_fragment_scan_options: ParquetFragmentScanOptions
        | dict[str, Any]
        | None = None,
        *,
        pre_buffer: bool = True,
        coerce_int96_timestamp_unit: str | None = None,
        thrift_string_size_limit: int | None = None,
        thrift_container_size_limit: int | None = None,
        schema_depth_limit: int | None = None,
        page_checksum_verification: bool = False,
        arrow_extensions_enabled: bool = False,
        binary_type: DataType | None = None,
        list_type: type[ListType | LargeListType] | None = None,
        use_buffered_stream: bool = False,
        buffer_size: int = 8192,
        dictionary_columns: Iterable[str] | None = None,
        cache_options: CacheOptions | None = None,
        decryption_config: ParquetDecryptionConfig | None = None,
        decryption_properties: FileDecryptionProperties | None = None,
    ) -> None: ...
    @property
    def read_options(self) -> ParquetReadOptions: ...
    def make_write_options(self, **kwargs: Any) -> ParquetFileWriteOptions: ...
    def equals(self, other: ParquetFileFormat) -> bool: ...
    @property
    def default_extname(self) -> str: ...
    def make_fragment(
        self,
        file: Source | NativeFile,
        filesystem: FileSystem | None = None,
        partition_expression: Expression | None = None,
        row_groups: Iterable[int] | None = None,
        *,
        file_size: int | None = None,
    ) -> ParquetFileFragment: ...

class _NameStats(TypedDict):
    min: Any
    max: Any

class RowGroupInfo:
    __hash__: ClassVar[None]  # type: ignore[assignment]
    id: int
    metadata: RowGroupMetaData
    schema: Schema

    def __init__(self, id: int, metadata: RowGroupMetaData, schema: Schema) -> None: ...
    @property
    def num_rows(self) -> int: ...
    @property
    def total_byte_size(self) -> int: ...
    @property
    def statistics(self) -> dict[str, _NameStats]: ...

class ParquetFileFragment(FileFragment):
    def ensure_complete_metadata(self) -> None: ...
    @property
    def path(self) -> str: ...
    def open(self) -> NativeFile: ...
    @property
    def row_groups(self) -> list[RowGroupInfo]: ...
    @property
    def metadata(self) -> FileMetaData: ...
    @property
    def num_row_groups(self) -> int: ...
    def split_by_row_group(
        self, filter: Expression | None = None, schema: Schema | None = None
    ) -> list[ParquetFileFragment]: ...
    def subset(
        self,
        filter: Expression | None = None,
        schema: Schema | None = None,
        row_group_ids: Iterable[int] | None = None,
    ) -> ParquetFileFragment: ...

class ParquetReadOptions(_Weakrefable):
    __hash__: ClassVar[None]  # type: ignore[assignment]
    dictionary_columns: set[str]

    def __init__(
        self,
        dictionary_columns: Iterable[str] | None = None,
        coerce_int96_timestamp_unit: str | None = None,
        binary_type: DataType | None = None,
        list_type: type[ListType | LargeListType] | None = None,
    ) -> None: ...
    @property
    def coerce_int96_timestamp_unit(self) -> str: ...
    @coerce_int96_timestamp_unit.setter
    def coerce_int96_timestamp_unit(self, unit: str | None) -> None: ...
    @property
    def binary_type(self) -> DataType: ...
    @binary_type.setter
    def binary_type(self, type: DataType | None) -> None: ...
    @property
    def list_type(self) -> type[ListType | LargeListType]: ...
    @list_type.setter
    def list_type(self, type: type[ListType | LargeListType] | None) -> None: ...
    def equals(self, other: ParquetReadOptions) -> bool: ...

class ParquetFileWriteOptions(FileWriteOptions):
    def update(self, **kwargs: Any) -> None: ...

class ParquetFragmentScanOptions(FragmentScanOptions):
    use_buffered_stream: bool
    buffer_size: int
    pre_buffer: bool
    cache_options: CacheOptions
    thrift_string_size_limit: int
    thrift_container_size_limit: int
    schema_depth_limit: int
    @property
    def decryption_properties(self) -> FileDecryptionProperties | None: ...
    @decryption_properties.setter
    def decryption_properties(self, config: FileDecryptionProperties) -> None: ...
    @property
    def parquet_decryption_config(self) -> ParquetDecryptionConfig | None: ...
    @parquet_decryption_config.setter
    def parquet_decryption_config(self, config: ParquetDecryptionConfig) -> None: ...
    page_checksum_verification: bool
    arrow_extensions_enabled: bool

    def __init__(
        self,
        *,
        use_buffered_stream: bool = False,
        buffer_size: int = 8192,
        pre_buffer: bool = True,
        cache_options: CacheOptions | None = None,
        thrift_string_size_limit: int | None = None,
        thrift_container_size_limit: int | None = None,
        schema_depth_limit: int | None = None,
        decryption_config: ParquetDecryptionConfig | None = None,
        decryption_properties: FileDecryptionProperties | None = None,
        page_checksum_verification: bool = False,
        arrow_extensions_enabled: bool = False,
    ) -> None: ...
    def equals(self, other: ParquetFragmentScanOptions) -> bool: ...

class ParquetFactoryOptions(_Weakrefable):
    partition_base_dir: str
    @property
    def partitioning(self) -> Partitioning | None: ...
    @partitioning.setter
    def partitioning(self, value: Partitioning) -> None: ...
    @property
    def partitioning_factory(self) -> PartitioningFactory | None: ...
    @partitioning_factory.setter
    def partitioning_factory(self, value: PartitioningFactory) -> None: ...
    validate_column_chunk_paths: bool
    restrict_column_chunk_paths: bool

    def __init__(
        self,
        partition_base_dir: str | None = None,
        partitioning: Partitioning | PartitioningFactory | None = None,
        validate_column_chunk_paths: bool = False,
        restrict_column_chunk_paths: bool = True,
    ) -> None: ...

class ParquetDatasetFactory(DatasetFactory):
    def __init__(
        self,
        metadata_path: str,
        filesystem: FileSystem,
        format: ParquetFileFormat,
        options: ParquetFactoryOptions | None = None,
    ) -> None: ...
