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

from collections.abc import Callable, Iterable, Sequence
from typing import Any, Literal, TypeAlias, overload

from _typeshed import StrPath
from pyarrow._dataset import (
    CsvFileFormat,
    CsvFragmentScanOptions,
    Dataset,
    DatasetFactory,
    DirectoryPartitioning,
    FeatherFileFormat,
    FileFormat,
    FileFragment,
    FilenamePartitioning,
    FileSystemDataset,
    FileSystemDatasetFactory,
    FileSystemFactoryOptions,
    FileWriteOptions,
    FilteredDataset,
    FilteredFragment,
    Fragment,
    FragmentScanOptions,
    HivePartitioning,
    InMemoryDataset,
    IpcFileFormat,
    IpcFileWriteOptions,
    JsonFileFormat,
    JsonFragmentScanOptions,
    Partitioning,
    PartitioningFactory,
    Scanner,
    TaggedRecordBatch,
    UnionDataset,
    UnionDatasetFactory,
    WrittenFile,
    _InMemorySource,
    get_partition_keys,
)
from pyarrow._dataset_orc import OrcFileFormat
from pyarrow._dataset_parquet import (
    ParquetDatasetFactory,
    ParquetFactoryOptions,
    ParquetFileFormat,
    ParquetFileFragment,
    ParquetFileWriteOptions,
    ParquetFragmentScanOptions,
    ParquetReadOptions,
    RowGroupInfo,
)
from pyarrow._dataset_parquet_encryption import (
    ParquetDecryptionConfig,
    ParquetEncryptionConfig,
)
from pyarrow._stubs_typing import SupportsArrowStream
from pyarrow.compute import Expression, field, scalar
from pyarrow.lib import Array, RecordBatch, Schema

from .fs import FileInfo, _SupportedFileSystem

_orc_available: bool
_parquet_available: bool

__all__ = [
    "CsvFileFormat",
    "CsvFragmentScanOptions",
    "Dataset",
    "DatasetFactory",
    "DirectoryPartitioning",
    "FeatherFileFormat",
    "FileFormat",
    "FileFragment",
    "FilenamePartitioning",
    "FileSystemDataset",
    "FileSystemDatasetFactory",
    "FileSystemFactoryOptions",
    "FileWriteOptions",
    "FilteredDataset",
    "FilteredFragment",
    "Fragment",
    "FragmentScanOptions",
    "HivePartitioning",
    "InMemoryDataset",
    "IpcFileFormat",
    "IpcFileWriteOptions",
    "JsonFileFormat",
    "JsonFragmentScanOptions",
    "Partitioning",
    "PartitioningFactory",
    "Scanner",
    "TaggedRecordBatch",
    "UnionDataset",
    "UnionDatasetFactory",
    "WrittenFile",
    "get_partition_keys",
    # Orc
    "OrcFileFormat",
    # Parquet
    "ParquetDatasetFactory",
    "ParquetFactoryOptions",
    "ParquetFileFormat",
    "ParquetFileFragment",
    "ParquetFileWriteOptions",
    "ParquetFragmentScanOptions",
    "ParquetReadOptions",
    "RowGroupInfo",
    # Parquet Encryption
    "ParquetDecryptionConfig",
    "ParquetEncryptionConfig",
    # Compute
    "Expression",
    "field",
    "scalar",
    # Dataset
    "dataset",
    "partitioning",
    "parquet_dataset",
    "write_dataset",
]

_DatasetFormat: TypeAlias = Literal[
    "parquet", "ipc", "arrow", "feather", "csv", "json", "orc"
]

@overload
def partitioning(
    schema: Schema,
    field_names: None = None,
    flavor: Literal["hive", "filename"] | None = None,
    dictionaries: dict[str, Array] | None = None,
) -> Partitioning: ...
@overload
def partitioning(
    schema: Schema | None = None,
    field_names: list[str] | None = None,
    flavor: Literal["hive", "filename"] | None = None,
    dictionaries: dict[str, Array] | Literal["infer"] | None = None,
) -> Partitioning | PartitioningFactory: ...
def parquet_dataset(
    metadata_path: StrPath,
    schema: Schema | None = None,
    filesystem: _SupportedFileSystem | str | None = None,
    format: ParquetFileFormat | None = None,
    partitioning: Partitioning | PartitioningFactory | str | list[str] | None = None,
    partition_base_dir: str | None = None,
) -> FileSystemDataset: ...
@overload
def dataset(
    source: StrPath | Sequence[StrPath] | list[FileInfo] | tuple[FileInfo, ...],
    schema: Schema | None = None,
    format: FileFormat | _DatasetFormat | None = None,
    filesystem: _SupportedFileSystem | str | None = None,
    partitioning: Partitioning | PartitioningFactory | str | list[str] | None = None,
    partition_base_dir: str | None = None,
    exclude_invalid_files: bool | None = None,
    ignore_prefixes: list[str] | None = None,
) -> FileSystemDataset: ...
@overload
def dataset(
    source: Sequence[Dataset], schema: Schema | None = None
) -> UnionDataset: ...
@overload
def dataset(
    source: _InMemorySource, schema: Schema | None = None
) -> InMemoryDataset: ...
def write_dataset(
    data: _InMemorySource
    | Dataset
    | Scanner
    | Iterable[RecordBatch]
    | SupportsArrowStream,
    base_dir: StrPath,
    *,
    basename_template: str | None = None,
    format: FileFormat | _DatasetFormat | None = None,
    partitioning: Partitioning | list[str] | tuple[str, ...] | None = None,
    partitioning_flavor: Literal["hive", "filename"] | None = None,
    schema: Schema | None = None,
    filesystem: _SupportedFileSystem | str | None = None,
    file_options: FileWriteOptions | None = None,
    use_threads: bool = True,
    max_partitions: int | None = None,
    max_open_files: int | None = None,
    max_rows_per_file: int | None = None,
    min_rows_per_group: int | None = None,
    max_rows_per_group: int | None = None,
    file_visitor: Callable[[WrittenFile], object] | None = None,
    existing_data_behavior: Literal[
        "error", "overwrite_or_ignore", "delete_matching"
    ] = "error",
    create_dir: bool = True,
    preserve_order: bool = False,
) -> None: ...
def _get_partition_keys(partition_expression: Expression) -> dict[str, Any]: ...
