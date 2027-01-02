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

import enum
from collections.abc import Iterable, Iterator
from io import IOBase
from typing import IO, Any, NamedTuple, Self

import pandas as pd
from pyarrow._stubs_typing import (
    IpcSource,
    KeyValueMetadataInput,
    Sink,
    Source,
    SupportsArrowSchema,
    SupportsArrowStream,
    SupportsPyBuffer,
)
from pyarrow.lib import (
    Buffer,
    CacheOptions,
    Codec,
    DictionaryMemo,
    KeyValueMetadata,
    MemoryPool,
    NativeFile,
    RecordBatch,
    Schema,
    Table,
    Tensor,
    _Weakrefable,
)
from typing_extensions import CapsuleType

class MetadataVersion(enum.IntEnum):
    V1 = 0
    V2 = 1
    V3 = 2
    V4 = 3
    V5 = 4

class Alignment(enum.IntEnum):
    Any = 0
    At64Byte = 64
    DataTypeSpecific = -3

class WriteStats(NamedTuple):
    num_messages: int
    num_record_batches: int
    num_dictionary_batches: int
    num_dictionary_deltas: int
    num_replaced_dictionaries: int

class ReadStats(NamedTuple):
    num_messages: int
    num_record_batches: int
    num_dictionary_batches: int
    num_dictionary_deltas: int
    num_replaced_dictionaries: int

class IpcReadOptions(_Weakrefable):
    ensure_native_endian: bool
    use_threads: bool
    ensure_alignment: Alignment
    included_fields: list[int]
    pre_buffer_cache_options: CacheOptions

    def __init__(
        self,
        *,
        ensure_native_endian: bool = True,
        use_threads: bool = True,
        ensure_alignment: Alignment = ...,
        included_fields: list[int] | None = None,
        pre_buffer_cache_options: CacheOptions | None = None,
    ) -> None: ...

class IpcWriteOptions(_Weakrefable):
    metadata_version: MetadataVersion
    allow_64bit: bool
    use_legacy_format: bool
    @property
    def compression(self) -> str | None: ...
    @compression.setter
    def compression(self, value: Codec | str | None) -> None: ...
    use_threads: bool
    emit_dictionary_deltas: bool
    unify_dictionaries: bool

    def __init__(
        self,
        *,
        metadata_version: MetadataVersion = ...,
        allow_64bit: bool = False,
        use_legacy_format: bool = False,
        compression: Codec | str | None = None,
        use_threads: bool = True,
        emit_dictionary_deltas: bool = False,
        unify_dictionaries: bool = False,
    ) -> None: ...

class Message(_Weakrefable):
    @property
    def type(self) -> str: ...
    @property
    def metadata(self) -> Buffer: ...
    @property
    def metadata_version(self) -> MetadataVersion: ...
    @property
    def body(self) -> Buffer | None: ...
    def equals(self, other: Message) -> bool: ...
    def serialize_to(
        self,
        sink: NativeFile,
        alignment: int = 8,
        memory_pool: MemoryPool | None = None,
    ) -> None: ...
    def serialize(
        self, alignment: int = 8, memory_pool: MemoryPool | None = None
    ) -> Buffer: ...

class MessageReader(_Weakrefable):
    @staticmethod
    def open_stream(source: IpcSource) -> MessageReader: ...
    def __iter__(self) -> Self: ...
    def read_next_message(self) -> Message: ...

    __next__ = read_next_message

# ----------------------------------------------------------------------
# File and stream readers and writers

class _CRecordBatchWriter(_Weakrefable):
    def write(self, table_or_batch: Table | RecordBatch) -> None: ...
    def write_batch(
        self,
        batch: RecordBatch,
        custom_metadata: KeyValueMetadataInput | KeyValueMetadata | None = None,
    ) -> None: ...
    def write_table(self, table: Table, max_chunksize: int | None = None) -> None: ...
    def close(self) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None: ...
    @property
    def stats(self) -> WriteStats: ...

class _RecordBatchStreamWriter(_CRecordBatchWriter):
    @property
    def _use_legacy_format(self) -> bool: ...
    @property
    def _metadata_version(self) -> MetadataVersion: ...
    def _open(
        self,
        sink: Sink,
        schema: Schema,
        options: IpcWriteOptions = ...,
    ) -> None: ...

class _ReadPandasMixin:
    def read_pandas(self, **options: Any) -> pd.DataFrame: ...

class RecordBatchReader(_ReadPandasMixin, _Weakrefable):
    def __iter__(self) -> Self: ...
    def read_next_batch(self) -> RecordBatch: ...

    __next__ = read_next_batch
    @property
    def schema(self) -> Schema: ...
    def read_next_batch_with_custom_metadata(self) -> RecordBatchWithMetadata: ...
    def iter_batches_with_custom_metadata(
        self,
    ) -> Iterator[RecordBatchWithMetadata]: ...
    def read_all(self) -> Table: ...
    def close(self) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None: ...
    def cast(self, target_schema: Schema) -> RecordBatchReader: ...
    def _export_to_c(self, out_ptr: int) -> None: ...
    @staticmethod
    def _import_from_c(in_ptr: int) -> RecordBatchReader: ...
    def __arrow_c_stream__(
        self, requested_schema: CapsuleType | None = None
    ) -> CapsuleType: ...
    @staticmethod
    def _import_from_c_capsule(stream: CapsuleType) -> RecordBatchReader: ...
    @staticmethod
    def from_stream(
        data: SupportsArrowStream, schema: Schema | SupportsArrowSchema | None = None
    ) -> RecordBatchReader: ...
    @staticmethod
    def from_batches(
        schema: Schema, batches: Iterable[RecordBatch]
    ) -> RecordBatchReader: ...

class _RecordBatchStreamReader(RecordBatchReader):
    @property
    def stats(self) -> ReadStats: ...
    def _open(
        self,
        source: IpcSource,
        options: IpcReadOptions = ...,
        memory_pool: MemoryPool | None = None,
    ) -> None: ...

class _RecordBatchFileWriter(_RecordBatchStreamWriter):
    def _open(
        self,
        sink: Sink,
        schema: Schema,
        options: IpcWriteOptions = ...,
        metadata: KeyValueMetadataInput | KeyValueMetadata | None = None,
    ) -> None: ...

class RecordBatchWithMetadata(NamedTuple):
    batch: RecordBatch
    custom_metadata: KeyValueMetadata | None

class _RecordBatchFileReader(_ReadPandasMixin, _Weakrefable):
    @property
    def num_record_batches(self) -> int: ...
    def count_rows(self) -> int: ...
    def get_batch(self, i: int) -> RecordBatch: ...

    get_record_batch = get_batch
    def get_batch_with_custom_metadata(self, i: int) -> RecordBatchWithMetadata: ...
    def read_all(self) -> Table: ...
    def __enter__(self) -> Self: ...
    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None: ...
    @property
    def schema(self) -> Schema: ...
    @property
    def stats(self) -> ReadStats: ...
    @property
    def metadata(self) -> dict[bytes, bytes] | None: ...
    def _open(
        self,
        source: IpcSource,
        footer_offset: int | None = None,
        options: IpcReadOptions = ...,
        memory_pool: MemoryPool | None = None,
    ) -> None: ...

def get_tensor_size(tensor: Tensor) -> int: ...
def get_record_batch_size(batch: RecordBatch) -> int: ...
def write_tensor(tensor: Tensor, dest: NativeFile) -> int: ...
def read_tensor(
    source: NativeFile | IOBase | IO[bytes] | SupportsPyBuffer,
) -> Tensor: ...
def read_message(
    source: NativeFile | IOBase | IO[bytes] | SupportsPyBuffer,
) -> Message: ...
def read_schema(
    obj: Message | Source,
    dictionary_memo: DictionaryMemo | None = None,
) -> Schema: ...
def read_record_batch(
    obj: Message | NativeFile | IOBase | IO[bytes] | SupportsPyBuffer,
    schema: Schema,
    dictionary_memo: DictionaryMemo | None = None,
) -> RecordBatch: ...

__all__ = [
    "MetadataVersion",
    "Alignment",
    "WriteStats",
    "ReadStats",
    "IpcReadOptions",
    "IpcWriteOptions",
    "Message",
    "MessageReader",
    "_CRecordBatchWriter",
    "_RecordBatchStreamWriter",
    "_ReadPandasMixin",
    "RecordBatchReader",
    "_RecordBatchStreamReader",
    "_RecordBatchFileWriter",
    "RecordBatchWithMetadata",
    "_RecordBatchFileReader",
    "get_tensor_size",
    "get_record_batch_size",
    "write_tensor",
    "read_tensor",
    "read_message",
    "read_schema",
    "read_record_batch",
]
