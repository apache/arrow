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
    _SupportedFileSystem,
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

FileStats = FileInfo

def copy_files(
    source: str,
    destination: str,
    source_filesystem: _SupportedFileSystem | None = None,
    destination_filesystem: _SupportedFileSystem | None = None,
    *,
    chunk_size: int = ...,
    use_threads: bool = True,
) -> None: ...
def _ensure_filesystem(
    filesystem: FileSystem | str | object, *, use_mmap: bool = False
) -> FileSystem: ...
def _resolve_filesystem_and_path(
    path: str | object,
    filesystem: FileSystem | str | object | None = None,
    *,
    memory_map: bool = False,
) -> tuple[FileSystem, str]: ...

# All abstract methods are implemented via fsspec delegation.
class FSSpecHandler(FileSystemHandler):  # type: ignore[misc]
    fs: _SupportedFileSystem
    def __init__(self, fs: _SupportedFileSystem) -> None: ...
