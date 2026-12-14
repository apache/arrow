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

from collections.abc import Callable, Iterable, Iterator
from typing import (
    IO,
    Any,
    Generic,
    Literal,
    NamedTuple,
    Self,
    TypeAlias,
    TypeVar,
)

from _typeshed import StrPath

from . import _json, _parquet, csv, lib
from ._acero import ExecNodeOptions
from ._fs import FileInfo, FileSelector, FileSystem
from ._stubs_typing import Indices, JoinType, Order, SupportsArrowStream
from .compute import Expression
from .fs import _SupportedFileSystem
from .ipc import IpcWriteOptions, RecordBatchReader

_Columns: TypeAlias = list[str] | dict[str, Expression]

class Dataset(lib._Weakrefable):
    @property
    def partition_expression(self) -> Expression: ...
    def replace_schema(self, schema: lib.Schema) -> Self: ...
    def get_fragments(self, filter: Expression | None = None) -> Iterator[Fragment]: ...
    def scanner(
        self,
        columns: _Columns | None = None,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: lib.MemoryPool | None = None,
    ) -> Scanner: ...
    def to_batches(
        self,
        columns: _Columns | None = None,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: lib.MemoryPool | None = None,
    ) -> Iterator[lib.RecordBatch]: ...
    def to_table(
        self,
        columns: _Columns | None = None,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: lib.MemoryPool | None = None,
    ) -> lib.Table: ...
    def take(
        self,
        indices: Indices,
        columns: _Columns | None = None,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: lib.MemoryPool | None = None,
    ) -> lib.Table: ...
    def head(
        self,
        num_rows: int,
        columns: _Columns | None = None,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: lib.MemoryPool | None = None,
    ) -> lib.Table: ...
    def count_rows(
        self,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: lib.MemoryPool | None = None,
    ) -> int: ...
    @property
    def schema(self) -> lib.Schema: ...
    def filter(self, expression: Expression) -> Self: ...
    def sort_by(
        self, sorting: str | list[tuple[str, Order]], **kwargs: Any
    ) -> InMemoryDataset: ...
    def join(
        self,
        right_dataset: Dataset,
        keys: str | list[str],
        right_keys: str | list[str] | None = None,
        join_type: JoinType = "left outer",
        left_suffix: str | None = None,
        right_suffix: str | None = None,
        coalesce_keys: bool = True,
        use_threads: bool = True,
    ) -> InMemoryDataset: ...
    def join_asof(
        self,
        right_dataset: Dataset,
        on: str,
        by: str | list[str],
        tolerance: int,
        right_on: str | list[str] | None = None,
        right_by: str | list[str] | None = None,
    ) -> InMemoryDataset: ...

_InMemorySource: TypeAlias = (
    lib.Table
    | lib.RecordBatch
    | lib.RecordBatchReader
    | list[lib.Table]
    | list[lib.RecordBatch]
    | list[lib.Table | lib.RecordBatch]
    | tuple[lib.Table | lib.RecordBatch, ...]
)

class InMemoryDataset(Dataset):
    def __init__(
        self, source: _InMemorySource, schema: lib.Schema | None = None
    ) -> None: ...

class FilteredDataset(Dataset):
    def __init__(self, child: Dataset, filter: Expression) -> None: ...
    @property
    def child(self) -> Dataset: ...
    @property
    def filter_expression(self) -> Expression: ...

class UnionDataset(Dataset):
    def __init__(self, schema: lib.Schema, children: list[Dataset]) -> None: ...
    @property
    def children(self) -> list[Dataset]: ...

class FileSystemDataset(Dataset):
    def __init__(
        self,
        fragments: list[Fragment],
        schema: lib.Schema,
        format: FileFormat,
        filesystem: _SupportedFileSystem | None = None,
        root_partition: Expression | None = None,
    ) -> None: ...
    @classmethod
    def from_paths(
        cls,
        paths: list[str],
        schema: lib.Schema,
        format: FileFormat,
        filesystem: FileSystem,
        partitions: list[Expression] | None = None,
        root_partition: Expression | None = None,
    ) -> FileSystemDataset: ...
    @property
    def filesystem(self) -> FileSystem: ...
    @property
    def partitioning(self) -> Partitioning | None: ...
    @property
    def files(self) -> list[str]: ...
    @property
    def format(self) -> FileFormat: ...

class FileWriteOptions(lib._Weakrefable):
    @property
    def format(self) -> FileFormat: ...

class FileFormat(lib._Weakrefable):
    def inspect(
        self,
        file: StrPath | IO[Any] | lib.Buffer | lib.BufferReader,
        filesystem: _SupportedFileSystem | None = None,
    ) -> lib.Schema: ...
    def make_fragment(
        self,
        file: StrPath | IO[Any] | lib.Buffer | lib.BufferReader,
        filesystem: _SupportedFileSystem | None = None,
        partition_expression: Expression | None = None,
        *,
        file_size: int | None = None,
    ) -> FileFragment: ...
    def make_write_options(self) -> FileWriteOptions: ...
    @property
    def default_extname(self) -> str: ...
    @property
    def default_fragment_scan_options(self) -> FragmentScanOptions: ...
    @default_fragment_scan_options.setter
    def default_fragment_scan_options(self, options: FragmentScanOptions) -> None: ...

class Fragment(lib._Weakrefable):
    @property
    def physical_schema(self) -> lib.Schema: ...
    @property
    def partition_expression(self) -> Expression: ...
    def scanner(
        self,
        schema: lib.Schema | None = None,
        columns: _Columns | None = None,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: lib.MemoryPool | None = None,
    ) -> Scanner: ...
    def to_batches(
        self,
        schema: lib.Schema | None = None,
        columns: _Columns | None = None,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: lib.MemoryPool | None = None,
    ) -> Iterator[lib.RecordBatch]: ...
    def to_table(
        self,
        schema: lib.Schema | None = None,
        columns: _Columns | None = None,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: lib.MemoryPool | None = None,
    ) -> lib.Table: ...
    def take(
        self,
        indices: Indices,
        columns: _Columns | None = None,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: lib.MemoryPool | None = None,
    ) -> lib.Table: ...
    def head(
        self,
        num_rows: int,
        columns: _Columns | None = None,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: lib.MemoryPool | None = None,
    ) -> lib.Table: ...
    def count_rows(
        self,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: lib.MemoryPool | None = None,
    ) -> int: ...

class FilteredFragment(Fragment):
    @property
    def fragment(self) -> Fragment: ...
    @property
    def filter_expression(self) -> Expression: ...

class FileFragment(Fragment):
    def open(self) -> lib.NativeFile: ...
    @property
    def path(self) -> str: ...
    @property
    def filesystem(self) -> FileSystem | None: ...
    @property
    def buffer(self) -> lib.Buffer | None: ...
    @property
    def format(self) -> FileFormat: ...

class FragmentScanOptions(lib._Weakrefable):
    @property
    def type_name(self) -> str: ...

class IpcFileWriteOptions(FileWriteOptions):
    @property
    def write_options(self) -> IpcWriteOptions: ...
    @write_options.setter
    def write_options(self, write_options: IpcWriteOptions) -> None: ...

class IpcFileFormat(FileFormat):
    def equals(self, other: IpcFileFormat) -> bool: ...
    def make_write_options(self, **kwargs: Any) -> IpcFileWriteOptions: ...
    @property
    def default_extname(self) -> str: ...

class FeatherFileFormat(IpcFileFormat): ...

class CsvFileFormat(FileFormat):
    def __init__(
        self,
        parse_options: csv.ParseOptions | None = None,
        default_fragment_scan_options: CsvFragmentScanOptions | None = None,
        convert_options: csv.ConvertOptions | None = None,
        read_options: csv.ReadOptions | None = None,
    ) -> None: ...
    def make_write_options(self, **kwargs: Any) -> CsvFileWriteOptions: ...
    @property
    def parse_options(self) -> csv.ParseOptions: ...
    @parse_options.setter
    def parse_options(self, parse_options: csv.ParseOptions) -> None: ...
    def equals(self, other: CsvFileFormat) -> bool: ...

class CsvFragmentScanOptions(FragmentScanOptions):
    convert_options: csv.ConvertOptions
    read_options: csv.ReadOptions

    def __init__(
        self,
        convert_options: csv.ConvertOptions | None = None,
        read_options: csv.ReadOptions | None = None,
    ) -> None: ...
    def equals(self, other: CsvFragmentScanOptions) -> bool: ...

class CsvFileWriteOptions(FileWriteOptions):
    write_options: csv.WriteOptions

class JsonFileFormat(FileFormat):
    def __init__(
        self,
        default_fragment_scan_options: JsonFragmentScanOptions | None = None,
        parse_options: _json.ParseOptions | None = None,
        read_options: _json.ReadOptions | None = None,
    ) -> None: ...
    def equals(self, other: JsonFileFormat) -> bool: ...

class JsonFragmentScanOptions(FragmentScanOptions):
    parse_options: _json.ParseOptions
    read_options: _json.ReadOptions

    def __init__(
        self,
        parse_options: _json.ParseOptions | None = None,
        read_options: _json.ReadOptions | None = None,
    ) -> None: ...
    def equals(self, other: JsonFragmentScanOptions) -> bool: ...

class Partitioning(lib._Weakrefable):
    def parse(self, path: str) -> Expression: ...
    def format(self, expr: Expression) -> tuple[str, str]: ...
    @property
    def schema(self) -> lib.Schema: ...

class PartitioningFactory(lib._Weakrefable):
    @property
    def type_name(self) -> str: ...

class KeyValuePartitioning(Partitioning):
    @property
    def dictionaries(self) -> list[Any]: ...

class DirectoryPartitioning(KeyValuePartitioning):
    @staticmethod
    def discover(
        field_names: list[str] | None = None,
        infer_dictionary: bool = False,
        max_partition_dictionary_size: int = 0,
        schema: lib.Schema | None = None,
        segment_encoding: Literal["uri", "none"] = "uri",
    ) -> PartitioningFactory: ...
    def __init__(
        self,
        schema: lib.Schema,
        dictionaries: dict[str, lib.Array] | None = None,
        segment_encoding: Literal["uri", "none"] = "uri",
    ) -> None: ...

class HivePartitioning(KeyValuePartitioning):
    def __init__(
        self,
        schema: lib.Schema,
        dictionaries: dict[str, lib.Array] | None = None,
        null_fallback: str = "__HIVE_DEFAULT_PARTITION__",
        segment_encoding: Literal["uri", "none"] = "uri",
    ) -> None: ...
    @staticmethod
    def discover(
        infer_dictionary: bool = False,
        max_partition_dictionary_size: int = 0,
        null_fallback: str = "__HIVE_DEFAULT_PARTITION__",
        schema: lib.Schema | None = None,
        segment_encoding: Literal["uri", "none"] = "uri",
    ) -> PartitioningFactory: ...

class FilenamePartitioning(KeyValuePartitioning):
    def __init__(
        self,
        schema: lib.Schema,
        dictionaries: dict[str, lib.Array] | None = None,
        segment_encoding: Literal["uri", "none"] = "uri",
    ) -> None: ...
    @staticmethod
    def discover(
        field_names: list[str] | None = None,
        infer_dictionary: bool = False,
        schema: lib.Schema | None = None,
        segment_encoding: Literal["uri", "none"] = "uri",
    ) -> PartitioningFactory: ...

class DatasetFactory(lib._Weakrefable):
    root_partition: Expression
    def finish(self, schema: lib.Schema | None = None) -> Dataset: ...
    def inspect(
        self,
        *,
        promote_options: str = "default",
        fragments: int | None = None,
    ) -> lib.Schema: ...
    def inspect_schemas(self) -> list[lib.Schema]: ...

class FileSystemFactoryOptions(lib._Weakrefable):
    @property
    def partitioning(self) -> Partitioning | None: ...
    @partitioning.setter
    def partitioning(self, value: Partitioning) -> None: ...
    @property
    def partitioning_factory(self) -> PartitioningFactory | None: ...
    @partitioning_factory.setter
    def partitioning_factory(self, value: PartitioningFactory) -> None: ...
    partition_base_dir: str
    exclude_invalid_files: bool
    selector_ignore_prefixes: list[str]

    def __init__(
        self,
        partition_base_dir: str | None = None,
        partitioning: Partitioning | PartitioningFactory | None = None,
        exclude_invalid_files: bool | None = None,
        selector_ignore_prefixes: list[str] | None = None,
    ) -> None: ...

class FileSystemDatasetFactory(DatasetFactory):
    def __init__(
        self,
        filesystem: FileSystem,
        paths_or_selector: list[str]
        | tuple[str, ...]
        | list[FileInfo]
        | tuple[FileInfo, ...]
        | FileSelector,
        format: FileFormat,
        options: FileSystemFactoryOptions | None = None,
    ) -> None: ...

class UnionDatasetFactory(DatasetFactory):
    def __init__(self, factories: list[DatasetFactory]) -> None: ...

_RecordBatchT = TypeVar("_RecordBatchT", bound=lib.RecordBatch)

class RecordBatchIterator(lib._Weakrefable, Generic[_RecordBatchT]):
    def __iter__(self) -> Self: ...
    def __next__(self) -> _RecordBatchT: ...

class TaggedRecordBatch(NamedTuple):
    record_batch: lib.RecordBatch
    fragment: Fragment

class TaggedRecordBatchIterator(lib._Weakrefable):
    def __iter__(self) -> Self: ...
    def __next__(self) -> TaggedRecordBatch: ...

class Scanner(lib._Weakrefable):
    @staticmethod
    def from_dataset(
        dataset: Dataset,
        *,
        columns: _Columns | None = None,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: lib.MemoryPool | None = None,
    ) -> Scanner: ...
    @staticmethod
    def from_fragment(
        fragment: Fragment,
        *,
        schema: lib.Schema | None = None,
        columns: _Columns | None = None,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: lib.MemoryPool | None = None,
    ) -> Scanner: ...
    @staticmethod
    def from_batches(
        source: Iterable[lib.RecordBatch] | RecordBatchReader | SupportsArrowStream,
        *,
        schema: lib.Schema | None = None,
        columns: _Columns | None = None,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: lib.MemoryPool | None = None,
    ) -> Scanner: ...
    @property
    def dataset_schema(self) -> lib.Schema: ...
    @property
    def projected_schema(self) -> lib.Schema: ...
    def to_batches(self) -> Iterator[lib.RecordBatch]: ...
    def scan_batches(self) -> TaggedRecordBatchIterator: ...
    def to_table(self) -> lib.Table: ...
    def take(self, indices: Indices) -> lib.Table: ...
    def head(self, num_rows: int) -> lib.Table: ...
    def count_rows(self) -> int: ...
    def to_reader(self) -> RecordBatchReader: ...

def get_partition_keys(partition_expression: Expression) -> dict[str, Any]: ...

class WrittenFile(lib._Weakrefable):
    path: str
    metadata: _parquet.FileMetaData | None
    size: int
    def __init__(
        self, path: str, metadata: _parquet.FileMetaData | None, size: int
    ) -> None: ...

def _filesystemdataset_write(
    data: Scanner,
    base_dir: StrPath,
    basename_template: str,
    filesystem: _SupportedFileSystem,
    partitioning: Partitioning,
    preserve_order: bool,
    file_options: FileWriteOptions,
    max_partitions: int,
    file_visitor: Callable[[WrittenFile], None] | None,
    existing_data_behavior: Literal["error", "overwrite_or_ignore", "delete_matching"],
    max_open_files: int,
    max_rows_per_file: int,
    min_rows_per_group: int,
    max_rows_per_group: int,
    create_dir: bool,
) -> None: ...

class _ScanNodeOptions(ExecNodeOptions):
    def _set_options(self, dataset: Dataset, scan_options: dict[str, Any]) -> None: ...

class ScanNodeOptions(_ScanNodeOptions):
    def __init__(
        self, dataset: Dataset, *, require_sequenced_output: bool = False, **kwargs: Any
    ) -> None: ...
