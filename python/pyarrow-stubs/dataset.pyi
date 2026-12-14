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
    CsvFileFormat as CsvFileFormat,
    CsvFragmentScanOptions as CsvFragmentScanOptions,
    Dataset as Dataset,
    DatasetFactory as DatasetFactory,
    DirectoryPartitioning as DirectoryPartitioning,
    FeatherFileFormat as FeatherFileFormat,
    FileFormat as FileFormat,
    FileFragment as FileFragment,
    FilenamePartitioning as FilenamePartitioning,
    FileSystemDataset as FileSystemDataset,
    FileSystemDatasetFactory as FileSystemDatasetFactory,
    FileSystemFactoryOptions as FileSystemFactoryOptions,
    FileWriteOptions as FileWriteOptions,
    FilteredDataset as FilteredDataset,
    FilteredFragment as FilteredFragment,
    Fragment as Fragment,
    FragmentScanOptions as FragmentScanOptions,
    HivePartitioning as HivePartitioning,
    InMemoryDataset as InMemoryDataset,
    IpcFileFormat as IpcFileFormat,
    IpcFileWriteOptions as IpcFileWriteOptions,
    JsonFileFormat as JsonFileFormat,
    JsonFragmentScanOptions as JsonFragmentScanOptions,
    Partitioning as Partitioning,
    PartitioningFactory as PartitioningFactory,
    Scanner as Scanner,
    TaggedRecordBatch as TaggedRecordBatch,
    UnionDataset as UnionDataset,
    UnionDatasetFactory as UnionDatasetFactory,
    WrittenFile as WrittenFile,
    _InMemorySource,
    get_partition_keys as get_partition_keys,
)
from pyarrow._dataset_orc import OrcFileFormat as OrcFileFormat
from pyarrow._dataset_parquet import (
    ParquetDatasetFactory as ParquetDatasetFactory,
    ParquetFactoryOptions as ParquetFactoryOptions,
    ParquetFileFormat as ParquetFileFormat,
    ParquetFileFragment as ParquetFileFragment,
    ParquetFileWriteOptions as ParquetFileWriteOptions,
    ParquetFragmentScanOptions as ParquetFragmentScanOptions,
    ParquetReadOptions as ParquetReadOptions,
    RowGroupInfo as RowGroupInfo,
)
from pyarrow._dataset_parquet_encryption import (
    ParquetDecryptionConfig as ParquetDecryptionConfig,
    ParquetEncryptionConfig as ParquetEncryptionConfig,
)
from pyarrow._stubs_typing import SupportsArrowStream
from pyarrow.compute import (
    Expression as Expression,
    field as field,
    scalar as scalar,
)
from pyarrow.lib import Array, RecordBatch, Schema

from .fs import FileInfo, _SupportedFileSystem

_orc_available: bool
_parquet_available: bool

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
    schema: Schema,
    field_names: None = None,
    flavor: Literal["hive", "filename"] | None = None,
    *,
    dictionaries: Literal["infer"],
) -> PartitioningFactory: ...
@overload
def partitioning(
    schema: None = None,
    field_names: list[str] | None = None,
    flavor: Literal["hive", "filename"] | None = None,
    dictionaries: dict[str, Array] | Literal["infer"] | None = None,
) -> PartitioningFactory: ...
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
    *,
    restrict_column_chunk_paths: bool = True,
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
