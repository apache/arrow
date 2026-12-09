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

from typing import ClassVar, TypeAlias, TypeVar, overload

from _typeshed import StrPath
from fsspec import AbstractFileSystem

# Placeholder (Any) until io.pyi is annotated; mypy rejects it as a type
# when imported through pyarrow.lib.
from pyarrow.__lib.io import NativeFile
from pyarrow._azurefs import AzureFileSystem as AzureFileSystem
from pyarrow._fs import (
    FileInfo as FileInfo,
    FileSelector as FileSelector,
    FileSystem as FileSystem,
    FileSystemHandler as FileSystemHandler,
    FileType as FileType,
    LocalFileSystem as LocalFileSystem,
    PyFileSystem as PyFileSystem,
    SubTreeFileSystem as SubTreeFileSystem,
    _MockFileSystem as _MockFileSystem,
)
from pyarrow._gcsfs import GcsFileSystem as GcsFileSystem
from pyarrow._hdfs import HadoopFileSystem as HadoopFileSystem
from pyarrow._s3fs import (
    AwsDefaultS3RetryStrategy as AwsDefaultS3RetryStrategy,
    AwsStandardS3RetryStrategy as AwsStandardS3RetryStrategy,
    S3FileSystem as S3FileSystem,
    S3LogLevel as S3LogLevel,
    S3RetryStrategy as S3RetryStrategy,
    ensure_s3_finalized as ensure_s3_finalized,
    ensure_s3_initialized as ensure_s3_initialized,
    finalize_s3 as finalize_s3,
    initialize_s3 as initialize_s3,
    resolve_s3_region as resolve_s3_region,
)
from pyarrow._stubs_typing import MetadataMapping
from pyarrow.lib import KeyValueMetadata

_SupportedFileSystem: TypeAlias = AbstractFileSystem | FileSystem
_FileT = TypeVar("_FileT")

FileStats = FileInfo

def _ensure_filesystem(
    filesystem: _SupportedFileSystem | str, *, use_mmap: bool = False
) -> FileSystem: ...
@overload
def _resolve_filesystem_and_path(
    path: StrPath,
    filesystem: _SupportedFileSystem | str | None = None,
    *,
    memory_map: bool = False,
) -> tuple[FileSystem, str]: ...
@overload
def _resolve_filesystem_and_path(
    path: _FileT,
    filesystem: _SupportedFileSystem | str | None = None,
    *,
    memory_map: bool = False,
) -> tuple[FileSystem, str] | tuple[None, _FileT]: ...
def copy_files(
    source: StrPath,
    destination: StrPath,
    source_filesystem: _SupportedFileSystem | str | None = None,
    destination_filesystem: _SupportedFileSystem | str | None = None,
    *,
    chunk_size: int = ...,
    use_threads: bool = True,
) -> None: ...

class FSSpecHandler(FileSystemHandler):
    __hash__: ClassVar[None]  # type: ignore[assignment]
    fs: AbstractFileSystem
    def __init__(self, fs: AbstractFileSystem) -> None: ...
    def get_type_name(self) -> str: ...
    def normalize_path(self, path: str) -> str: ...
    def get_file_info(self, paths: list[str]) -> list[FileInfo]: ...
    def get_file_info_selector(self, selector: FileSelector) -> list[FileInfo]: ...
    def create_dir(self, path: str, recursive: bool) -> None: ...
    def delete_dir(self, path: str) -> None: ...
    def delete_dir_contents(self, path: str, missing_dir_ok: bool = False) -> None: ...
    def delete_root_dir_contents(self) -> None: ...
    def delete_file(self, path: str) -> None: ...
    def move(self, src: str, dest: str) -> None: ...
    def copy_file(self, src: str, dest: str) -> None: ...
    def open_input_stream(self, path: str) -> NativeFile: ...
    def open_input_file(self, path: str) -> NativeFile: ...
    def open_output_stream(
        self, path: str, metadata: MetadataMapping | KeyValueMetadata | None
    ) -> NativeFile: ...
    def open_append_stream(
        self, path: str, metadata: MetadataMapping | KeyValueMetadata | None
    ) -> NativeFile: ...
