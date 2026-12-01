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
from collections.abc import Callable, Iterable
from io import IOBase
from typing import Any, Literal, Self, SupportsIndex, TypeAlias, overload

from _typeshed import StrPath, SupportsRead
from pyarrow._stubs_typing import Compression, SupportPyBuffer, SupportsReadWrite
from pyarrow.lib import (
    Device,
    DeviceAllocationType,
    KeyValueMetadata,
    MemoryManager,
    MemoryPool,
    _Weakrefable,
)

def io_thread_count() -> int: ...
def set_io_thread_count(count: int) -> None: ...

_Mode: TypeAlias = Literal["rb", "wb", "rb+", "ab"]

class NativeFile(_Weakrefable):
    _default_chunk_size: int

    def __enter__(self) -> Self: ...
    def __exit__(self, exc_type: object, exc_value: object, tb: object) -> None: ...
    @property
    def mode(self) -> _Mode: ...
    def readable(self) -> bool: ...
    def writable(self) -> bool: ...
    def seekable(self) -> bool: ...
    def isatty(self) -> bool: ...
    def fileno(self) -> int: ...
    @property
    def closed(self) -> bool: ...
    def close(self) -> None: ...
    def size(self) -> int: ...
    def metadata(self) -> KeyValueMetadata: ...
    def tell(self) -> int: ...
    def seek(self, position: int, whence: int = 0) -> int: ...
    def flush(self) -> None: ...
    def write(self, data: bytes | SupportPyBuffer) -> int: ...
    def read(self, nbytes: int | None = None) -> bytes: ...
    def get_stream(self, file_offset: int, nbytes: int) -> NativeFile: ...
    def read_at(self, nbytes: int, offset: int) -> bytes: ...
    def read1(self, nbytes: int | None = None) -> bytes: ...
    def readall(self) -> bytes: ...
    def readinto(self, b: SupportPyBuffer) -> int: ...
    def readline(self, size: int | None = None) -> bytes: ...
    def readlines(self, hint: int | None = None) -> list[bytes]: ...
    def __iter__(self) -> Self: ...
    def __next__(self) -> bytes: ...
    def read_buffer(self, nbytes: int | None = None) -> Buffer: ...
    def truncate(self) -> None: ...
    def writelines(self, lines: Iterable[bytes | SupportPyBuffer]) -> None: ...
    def download(
        self,
        stream_or_path: StrPath | SupportsReadWrite,
        buffer_size: int | None = None,
    ) -> None: ...
    def upload(
        self, stream: SupportsRead[bytes], buffer_size: int | None = None
    ) -> None: ...

# ----------------------------------------------------------------------
# Python file-like objects

class PythonFile(NativeFile):
    def __init__(
        self, handle: IOBase, mode: Literal["r", "w"] | None = None
    ) -> None: ...
    def truncate(self, pos: int | None = None) -> None: ...

class MemoryMappedFile(NativeFile):
    @staticmethod
    def create(path: str, size: int) -> MemoryMappedFile: ...
    def _open(
        self, path: str, mode: Literal["r", "rb", "w", "wb", "r+", "r+b", "rb+"] = "r"
    ) -> None: ...
    def resize(self, new_size: int) -> None: ...

def memory_map(
    path: str, mode: Literal["r", "rb", "w", "wb", "r+", "r+b", "rb+"] = "r"
) -> MemoryMappedFile: ...

create_memory_map = MemoryMappedFile.create

class OSFile(NativeFile):
    def __init__(
        self,
        path: str,
        mode: Literal["r", "rb", "w", "wb", "a", "ab"],
        memory_pool: MemoryPool | None = None,
    ) -> None: ...

class FixedSizeBufferWriter(NativeFile):
    def __init__(self, buffer: Buffer) -> None: ...
    def set_memcopy_threads(self, num_threads: int) -> None: ...
    def set_memcopy_blocksize(self, blocksize: int) -> None: ...
    def set_memcopy_threshold(self, threshold: int) -> None: ...

# ----------------------------------------------------------------------
# Arrow buffers

class Buffer(_Weakrefable):
    def __len__(self) -> int: ...
    def _assert_cpu(self) -> None: ...
    @property
    def size(self) -> int: ...
    @property
    def address(self) -> int: ...
    def hex(self) -> bytes: ...
    @property
    def is_mutable(self) -> bool: ...
    @property
    def is_cpu(self) -> bool: ...
    @property
    def device(self) -> Device: ...
    @property
    def memory_manager(self) -> MemoryManager: ...
    @property
    def device_type(self) -> DeviceAllocationType: ...
    @property
    def parent(self) -> Buffer | None: ...
    @overload
    def __getitem__(self, key: builtins.slice, /) -> Self: ...
    @overload
    def __getitem__(self, key: int, /) -> int: ...
    def slice(self, offset: int = 0, length: int | None = None) -> Self: ...
    def equals(self, other: Buffer) -> bool: ...
    def __reduce_ex__(self, protocol: SupportsIndex) -> str | tuple[Any, ...]: ...
    def to_pybytes(self) -> bytes: ...
    def __buffer__(self, flags: int, /) -> memoryview: ...

class ResizableBuffer(Buffer):
    def resize(self, new_size: int, shrink_to_fit: bool = False) -> None: ...

@overload
def allocate_buffer(
    size: int, memory_pool: MemoryPool | None = None, resizable: Literal[False] = False
) -> Buffer: ...
@overload
def allocate_buffer(
    size: int, memory_pool: MemoryPool | None = None, *, resizable: Literal[True]
) -> ResizableBuffer: ...
@overload
def allocate_buffer(
    size: int, memory_pool: MemoryPool | None, resizable: Literal[True]
) -> ResizableBuffer: ...
@overload
def allocate_buffer(
    size: int, memory_pool: MemoryPool | None = None, resizable: bool = False
) -> Buffer: ...

# ----------------------------------------------------------------------
# Arrow Stream
class BufferOutputStream(NativeFile):
    def __init__(self, memory_pool: MemoryPool | None = None) -> None: ...
    def getvalue(self) -> Buffer: ...

class MockOutputStream(NativeFile): ...

class BufferReader(NativeFile):
    def __init__(self, obj: Buffer | bytes | SupportPyBuffer) -> None: ...

class CompressedInputStream(NativeFile):
    def __init__(
        self,
        stream: StrPath | NativeFile | IOBase,
        compression: Literal["bz2", "brotli", "gzip", "lz4", "zstd"],
    ) -> None: ...

class CompressedOutputStream(NativeFile):
    def __init__(
        self,
        stream: StrPath | NativeFile | IOBase,
        compression: Literal["bz2", "brotli", "gzip", "lz4", "zstd"],
    ) -> None: ...

class BufferedInputStream(NativeFile):
    def __init__(
        self,
        stream: NativeFile,
        buffer_size: int,
        memory_pool: MemoryPool | None = None,
    ) -> None: ...
    def detach(self) -> NativeFile: ...

class BufferedOutputStream(NativeFile):
    def __init__(
        self,
        stream: NativeFile,
        buffer_size: int,
        memory_pool: MemoryPool | None = None,
    ) -> None: ...
    def detach(self) -> NativeFile: ...

class TransformInputStream(NativeFile):
    def __init__(
        self, stream: NativeFile, transform_func: Callable[[Buffer], Any]
    ) -> None: ...

class Transcoder:
    def __init__(self, decoder: Any, encoder: Any) -> None: ...
    def __call__(self, buf: Buffer) -> bytes: ...

def transcoding_input_stream(
    stream: NativeFile, src_encoding: str, dest_encoding: str
) -> TransformInputStream: ...
def py_buffer(obj: SupportPyBuffer) -> Buffer: ...
def foreign_buffer(address: int, size: int, base: Any | None = None) -> Buffer: ...
def as_buffer(o: Buffer | SupportPyBuffer) -> Buffer: ...

# ---------------------------------------------------------------------

class CacheOptions(_Weakrefable):
    hole_size_limit: int
    range_size_limit: int
    lazy: bool
    prefetch_limit: int
    def __init__(
        self,
        *,
        hole_size_limit: int | None = None,
        range_size_limit: int | None = None,
        lazy: bool = True,
        prefetch_limit: int = 0,
    ) -> None: ...
    @staticmethod
    def from_network_metrics(
        time_to_first_byte_millis: int,
        transfer_bandwidth_mib_per_sec: int,
        ideal_bandwidth_utilization_frac: float = 0.9,
        max_ideal_request_size_mib: int = 64,
    ) -> CacheOptions: ...

class Codec(_Weakrefable):
    def __init__(
        self, compression: Compression, compression_level: int | None = None
    ) -> None: ...
    @staticmethod
    def detect(path: StrPath) -> Codec: ...
    @staticmethod
    def is_available(compression: Compression) -> bool: ...
    @staticmethod
    def supports_compression_level(compression: Compression) -> int: ...
    @staticmethod
    def default_compression_level(compression: Compression) -> int: ...
    @staticmethod
    def minimum_compression_level(compression: Compression) -> int: ...
    @staticmethod
    def maximum_compression_level(compression: Compression) -> int: ...
    @property
    def name(self) -> Compression: ...
    @property
    def compression_level(self) -> int: ...
    @overload
    def compress(
        self,
        buf: Buffer | bytes | SupportPyBuffer,
        asbytes: Literal[False] = False,
        memory_pool: MemoryPool | None = None,
    ) -> Buffer: ...
    @overload
    def compress(
        self,
        buf: Buffer | bytes | SupportPyBuffer,
        asbytes: Literal[True],
        memory_pool: MemoryPool | None = None,
    ) -> bytes: ...
    @overload
    def compress(
        self,
        buf: Buffer | bytes | SupportPyBuffer,
        asbytes: bool = False,
        memory_pool: MemoryPool | None = None,
    ) -> Buffer | bytes: ...
    @overload
    def decompress(
        self,
        buf: Buffer | bytes | SupportPyBuffer,
        decompressed_size: int | None = None,
        asbytes: Literal[False] = False,
        memory_pool: MemoryPool | None = None,
    ) -> Buffer: ...
    @overload
    def decompress(
        self,
        buf: Buffer | bytes | SupportPyBuffer,
        decompressed_size: int | None = None,
        asbytes: Literal[True] = ...,
        memory_pool: MemoryPool | None = None,
    ) -> bytes: ...
    @overload
    def decompress(
        self,
        buf: Buffer | bytes | SupportPyBuffer,
        decompressed_size: int | None = None,
        asbytes: bool = False,
        memory_pool: MemoryPool | None = None,
    ) -> Buffer | bytes: ...

@overload
def compress(
    buf: Buffer | bytes | SupportPyBuffer,
    codec: Compression = "lz4",
    asbytes: Literal[False] = False,
    memory_pool: MemoryPool | None = None,
) -> Buffer: ...
@overload
def compress(
    buf: Buffer | bytes | SupportPyBuffer,
    codec: Compression = "lz4",
    asbytes: Literal[True] = ...,
    memory_pool: MemoryPool | None = None,
) -> bytes: ...
@overload
def compress(
    buf: Buffer | bytes | SupportPyBuffer,
    codec: Compression = "lz4",
    asbytes: bool = False,
    memory_pool: MemoryPool | None = None,
) -> Buffer | bytes: ...
@overload
def decompress(
    buf: Buffer | bytes | SupportPyBuffer,
    decompressed_size: int | None = None,
    codec: Compression = "lz4",
    asbytes: Literal[False] = False,
    memory_pool: MemoryPool | None = None,
) -> Buffer: ...
@overload
def decompress(
    buf: Buffer | bytes | SupportPyBuffer,
    decompressed_size: int | None = None,
    codec: Compression = "lz4",
    asbytes: Literal[True] = ...,
    memory_pool: MemoryPool | None = None,
) -> bytes: ...
@overload
def decompress(
    buf: Buffer | bytes | SupportPyBuffer,
    decompressed_size: int | None = None,
    codec: Compression = "lz4",
    asbytes: bool = False,
    memory_pool: MemoryPool | None = None,
) -> Buffer | bytes: ...
def input_stream(
    source: StrPath | Buffer | IOBase,
    compression: Literal["detect", "bz2", "brotli", "gzip", "lz4", "zstd"] = "detect",
    buffer_size: int | None = None,
) -> BufferReader: ...
def output_stream(
    source: StrPath | Buffer | IOBase,
    compression: Literal["detect", "bz2", "brotli", "gzip", "lz4", "zstd"] = "detect",
    buffer_size: int | None = None,
) -> NativeFile: ...

__all__ = [
    "io_thread_count",
    "set_io_thread_count",
    "NativeFile",
    "PythonFile",
    "MemoryMappedFile",
    "memory_map",
    "create_memory_map",
    "OSFile",
    "FixedSizeBufferWriter",
    "Buffer",
    "ResizableBuffer",
    "allocate_buffer",
    "BufferOutputStream",
    "MockOutputStream",
    "BufferReader",
    "CompressedInputStream",
    "CompressedOutputStream",
    "BufferedInputStream",
    "BufferedOutputStream",
    "TransformInputStream",
    "Transcoder",
    "transcoding_input_stream",
    "py_buffer",
    "foreign_buffer",
    "as_buffer",
    "CacheOptions",
    "Codec",
    "compress",
    "decompress",
    "input_stream",
    "output_stream",
]
