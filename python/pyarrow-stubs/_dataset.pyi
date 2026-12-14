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

from collections.abc import Callable, Iterable, Iterator, Sequence
from typing import (
    Any,
    ClassVar,
    Literal,
    NamedTuple,
    Self,
    TypeAlias,
)

from _typeshed import StrPath

from . import _json, _parquet, csv
from ._acero import ExecNodeOptions
from ._fs import FileInfo, FileSelector, FileSystem
from ._stubs_typing import (
    Indices,
    JoinType,
    NullPlacement,
    Order,
    Source,
    SupportsArrowStream,
)
from .compute import Expression
from .ipc import IpcWriteOptions, RecordBatchReader
from .lib import (
    Array,
    Buffer,
    MemoryPool,
    NativeFile,
    RecordBatch,
    Schema,
    Table,
    _Weakrefable,
)

_Columns: TypeAlias = list[str] | dict[str, Expression]

class Dataset(_Weakrefable):
    @property
    def partition_expression(self) -> Expression: ...
    def replace_schema(self, schema: Schema) -> Self: ...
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
        memory_pool: MemoryPool | None = None,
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
        memory_pool: MemoryPool | None = None,
    ) -> Iterator[RecordBatch]: ...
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
        memory_pool: MemoryPool | None = None,
    ) -> Table: ...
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
        memory_pool: MemoryPool | None = None,
    ) -> Table: ...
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
        memory_pool: MemoryPool | None = None,
    ) -> Table: ...
    def count_rows(
        self,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: MemoryPool | None = None,
    ) -> int: ...
    @property
    def schema(self) -> Schema: ...
    def filter(self, expression: Expression) -> Self: ...
    def sort_by(
        self,
        sorting: str | Sequence[tuple[str, Order] | tuple[str, Order, NullPlacement]],
        **kwargs: Any,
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
        right_on: str | None = None,
        right_by: str | list[str] | None = None,
    ) -> InMemoryDataset: ...

_InMemorySource: TypeAlias = (
    Table
    | RecordBatch
    | RecordBatchReader
    | list[Table]
    | list[RecordBatch]
    | list[Table | RecordBatch]
    | tuple[Table | RecordBatch, ...]
)

class InMemoryDataset(Dataset):
    def __init__(
        self, source: _InMemorySource, schema: Schema | None = None
    ) -> None: ...

class FilteredDataset(Dataset):
    def __init__(self, child: Dataset, filter: Expression) -> None: ...
    @property
    def child(self) -> Dataset: ...
    @property
    def filter_expression(self) -> Expression: ...

class UnionDataset(Dataset):
    def __init__(self, schema: Schema, children: Iterable[Dataset]) -> None: ...
    @property
    def children(self) -> list[Dataset]: ...

class FileSystemDataset(Dataset):
    def __init__(
        self,
        fragments: Iterable[FileFragment],
        schema: Schema,
        format: FileFormat,
        filesystem: FileSystem | None = None,
        root_partition: Expression | None = None,
    ) -> None: ...
    @classmethod
    def from_paths(
        cls,
        paths: list[str],
        schema: Schema,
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
    def get_fragments(
        self, filter: Expression | None = None
    ) -> Iterator[FileFragment]: ...

class FileWriteOptions(_Weakrefable):
    @property
    def format(self) -> FileFormat: ...

class FileFormat(_Weakrefable):
    __hash__: ClassVar[None]  # type: ignore[assignment]
    default_fragment_scan_options: FragmentScanOptions | None
    def inspect(
        self,
        file: Source | NativeFile,
        filesystem: FileSystem | None = None,
    ) -> Schema: ...
    def make_fragment(
        self,
        file: Source | NativeFile,
        filesystem: FileSystem | None = None,
        partition_expression: Expression | None = None,
        *,
        file_size: int | None = None,
    ) -> FileFragment: ...
    def make_write_options(self) -> FileWriteOptions: ...
    @property
    def default_extname(self) -> str: ...

class Fragment(_Weakrefable):
    @property
    def physical_schema(self) -> Schema: ...
    @property
    def partition_expression(self) -> Expression: ...
    def scanner(
        self,
        schema: Schema | None = None,
        columns: _Columns | None = None,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: MemoryPool | None = None,
    ) -> Scanner: ...
    def to_batches(
        self,
        schema: Schema | None = None,
        columns: _Columns | None = None,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: MemoryPool | None = None,
    ) -> Iterator[RecordBatch]: ...
    def to_table(
        self,
        schema: Schema | None = None,
        columns: _Columns | None = None,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: MemoryPool | None = None,
    ) -> Table: ...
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
        memory_pool: MemoryPool | None = None,
    ) -> Table: ...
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
        memory_pool: MemoryPool | None = None,
    ) -> Table: ...
    def count_rows(
        self,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: MemoryPool | None = None,
    ) -> int: ...

class FilteredFragment(Fragment):
    @property
    def fragment(self) -> Fragment: ...
    @property
    def filter_expression(self) -> Expression: ...

class FileFragment(Fragment):
    def open(self) -> NativeFile: ...
    @property
    def path(self) -> str: ...
    @property
    def filesystem(self) -> FileSystem | None: ...
    @property
    def buffer(self) -> Buffer | None: ...
    @property
    def format(self) -> FileFormat: ...

class FragmentScanOptions(_Weakrefable):
    __hash__: ClassVar[None]  # type: ignore[assignment]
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
        default_fragment_scan_options: CsvFragmentScanOptions
        | dict[str, Any]
        | None = None,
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
        default_fragment_scan_options: JsonFragmentScanOptions
        | dict[str, Any]
        | None = None,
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

class Partitioning(_Weakrefable):
    __hash__: ClassVar[None]  # type: ignore[assignment]
    def parse(self, path: str) -> Expression: ...
    def format(self, expr: Expression) -> tuple[str, str]: ...
    @property
    def schema(self) -> Schema: ...

class PartitioningFactory(_Weakrefable):
    @property
    def type_name(self) -> str: ...

class KeyValuePartitioning(Partitioning):
    @property
    def dictionaries(self) -> list[Array | None]: ...

class DirectoryPartitioning(KeyValuePartitioning):
    @staticmethod
    def discover(
        field_names: list[str] | None = None,
        infer_dictionary: bool = False,
        max_partition_dictionary_size: int | None = 0,
        schema: Schema | None = None,
        segment_encoding: Literal["uri", "none"] = "uri",
    ) -> PartitioningFactory: ...
    def __init__(
        self,
        schema: Schema,
        dictionaries: dict[str, Array] | None = None,
        segment_encoding: Literal["uri", "none"] = "uri",
    ) -> None: ...

class HivePartitioning(KeyValuePartitioning):
    def __init__(
        self,
        schema: Schema,
        dictionaries: dict[str, Array] | None = None,
        null_fallback: str = "__HIVE_DEFAULT_PARTITION__",
        segment_encoding: Literal["uri", "none"] = "uri",
    ) -> None: ...
    @staticmethod
    def discover(
        infer_dictionary: bool = False,
        max_partition_dictionary_size: int | None = 0,
        null_fallback: str = "__HIVE_DEFAULT_PARTITION__",
        schema: Schema | None = None,
        segment_encoding: Literal["uri", "none"] = "uri",
    ) -> PartitioningFactory: ...

class FilenamePartitioning(KeyValuePartitioning):
    def __init__(
        self,
        schema: Schema,
        dictionaries: dict[str, Array] | None = None,
        segment_encoding: Literal["uri", "none"] = "uri",
    ) -> None: ...
    @staticmethod
    def discover(
        field_names: list[str] | None = None,
        infer_dictionary: bool = False,
        schema: Schema | None = None,
        segment_encoding: Literal["uri", "none"] = "uri",
    ) -> PartitioningFactory: ...

class DatasetFactory(_Weakrefable):
    root_partition: Expression
    def finish(self, schema: Schema | None = None) -> Dataset: ...
    def inspect(
        self,
        *,
        promote_options: str = "default",
        fragments: int | None = None,
    ) -> Schema: ...
    def inspect_schemas(self) -> list[Schema]: ...

class FileSystemFactoryOptions(_Weakrefable):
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

class RecordBatchIterator(_Weakrefable):
    def __iter__(self) -> Self: ...
    def __next__(self) -> RecordBatch: ...

class TaggedRecordBatch(NamedTuple):
    record_batch: RecordBatch
    fragment: Fragment

class TaggedRecordBatchIterator(_Weakrefable):
    def __iter__(self) -> Self: ...
    def __next__(self) -> TaggedRecordBatch: ...

class Scanner(_Weakrefable):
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
        memory_pool: MemoryPool | None = None,
    ) -> Scanner: ...
    @staticmethod
    def from_fragment(
        fragment: Fragment,
        *,
        schema: Schema | None = None,
        columns: _Columns | None = None,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: MemoryPool | None = None,
    ) -> Scanner: ...
    @staticmethod
    def from_batches(
        source: Iterable[RecordBatch] | RecordBatchReader | SupportsArrowStream,
        *,
        schema: Schema | None = None,
        columns: _Columns | None = None,
        filter: Expression | None = None,
        batch_size: int = ...,
        batch_readahead: int = 16,
        fragment_readahead: int = 4,
        fragment_scan_options: FragmentScanOptions | None = None,
        use_threads: bool = True,
        cache_metadata: bool = True,
        memory_pool: MemoryPool | None = None,
    ) -> Scanner: ...
    @property
    def dataset_schema(self) -> Schema: ...
    @property
    def projected_schema(self) -> Schema: ...
    def to_batches(self) -> Iterator[RecordBatch]: ...
    def scan_batches(self) -> TaggedRecordBatchIterator: ...
    def to_table(self) -> Table: ...
    def take(self, indices: Indices) -> Table: ...
    def head(self, num_rows: int) -> Table: ...
    def count_rows(self) -> int: ...
    def to_reader(self) -> RecordBatchReader: ...

def get_partition_keys(partition_expression: Expression) -> dict[str, Any]: ...

class WrittenFile(_Weakrefable):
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
    filesystem: FileSystem,
    partitioning: Partitioning,
    preserve_order: bool,
    file_options: FileWriteOptions,
    max_partitions: int,
    file_visitor: Callable[[WrittenFile], object] | None,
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
        self,
        dataset: Dataset,
        *,
        require_sequenced_output: bool = False,
        implicit_ordering: bool = False,
        **kwargs: Any,
    ) -> None: ...
