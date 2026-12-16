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

from collections.abc import Hashable, Mapping
import datetime as dt
import io
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, TypeAlias

import pytest

import pyarrow as pa
import pyarrow.fs as fs
from pyarrow.tests.util import _filesystem_uri, ProxyHandler

from _check import assert_type, check

_Metadata: TypeAlias = (
    Mapping[str, str | bytes]
    | Mapping[bytes, str | bytes]
    | Mapping[str | bytes, str | bytes]
)


class _MinimalHandler(fs.FileSystemHandler):
    def __init__(self, inner: fs.FileSystem) -> None:
        self._inner = inner

    def get_type_name(self) -> str:
        return "minimal"

    def get_file_info(self, paths: list[str]) -> list[fs.FileInfo]:
        return self._inner.get_file_info(paths)

    def get_file_info_selector(
        self, selector: fs.FileSelector
    ) -> list[fs.FileInfo]:
        return self._inner.get_file_info(selector)

    def create_dir(self, path: str, recursive: bool) -> None:
        self._inner.create_dir(path, recursive=recursive)

    def delete_dir(self, path: str) -> None:
        self._inner.delete_dir(path)

    def delete_dir_contents(
        self, path: str, missing_dir_ok: bool = False
    ) -> None:
        self._inner.delete_dir_contents(path, missing_dir_ok=missing_dir_ok)

    def delete_root_dir_contents(self) -> None:
        self._inner.delete_dir_contents("", accept_root_dir=True)

    def delete_file(self, path: str) -> None:
        self._inner.delete_file(path)

    def move(self, src: str, dest: str) -> None:
        self._inner.move(src, dest)

    def copy_file(self, src: str, dest: str) -> None:
        self._inner.copy_file(src, dest)

    def open_input_stream(self, path: str) -> pa.NativeFile:
        return self._inner.open_input_stream(path)

    def open_input_file(self, path: str) -> pa.NativeFile:
        return self._inner.open_input_file(path)

    def open_output_stream(
        self, path: str, metadata: _Metadata | None
    ) -> pa.NativeFile:
        return self._inner.open_output_stream(path, metadata=metadata)

    def open_append_stream(
        self, path: str, metadata: _Metadata | None
    ) -> pa.NativeFile:
        return self._inner.open_append_stream(path, metadata=metadata)

    def normalize_path(self, path: str) -> str:
        return self._inner.normalize_path(path)


def test_local_filesystem(tmp_path: Path) -> None:
    local = fs.LocalFileSystem(use_mmap=False)
    check(assert_type(local, fs.LocalFileSystem), fs.LocalFileSystem)
    check(assert_type(local.type_name, str), str)
    check(assert_type(local.equals(fs.LocalFileSystem()), bool), bool)

    file_path = str(tmp_path / "data.bin")
    md: dict[str, str] = {"Content-Type": "application/octet-stream"}
    with local.open_output_stream(file_path, metadata=md) as out:
        check(assert_type(out, pa.NativeFile), pa.NativeFile)
        out.write(b"hello")
    with local.open_append_stream(
        file_path, metadata=pa.KeyValueMetadata({"k": "v"})
    ) as app:
        check(assert_type(app, pa.NativeFile), pa.NativeFile)
        app.write(b" world")
    with local.open_input_stream(
        file_path, compression=None, buffer_size=1024
    ) as inp:
        check(assert_type(inp, pa.NativeFile), pa.NativeFile)
    with local.open_input_file(file_path) as ra:
        check(assert_type(ra, pa.NativeFile), pa.NativeFile)

    dir_info = local.get_file_info(str(tmp_path))
    check(assert_type(dir_info, fs.FileInfo), fs.FileInfo)
    check(assert_type(dir_info.type, fs.FileType), fs.FileType)
    check(assert_type(dir_info.is_file, bool), bool)
    check(assert_type(dir_info.path, str), str)
    check(assert_type(dir_info.base_name, str), str)
    check(assert_type(dir_info.extension, str), str)
    check(assert_type(dir_info.size, int | None), type(None))
    check(assert_type(dir_info.mtime, dt.datetime | None), dt.datetime)
    check(assert_type(dir_info.mtime_ns, int | None), int)

    file_info = local.get_file_info(file_path)
    check(assert_type(file_info.size, int | None), int)

    constructed = fs.FileInfo(
        "a/b.txt", fs.FileType.File, mtime=1.5, size=10
    )
    check(assert_type(constructed, fs.FileInfo), fs.FileInfo)
    check(assert_type(fs.FileStats("a/b.txt"), fs.FileInfo), fs.FileInfo)

    selector = fs.FileSelector(str(tmp_path), recursive=True)
    check(assert_type(selector.base_dir, str), str)
    selector.base_dir = str(tmp_path).encode()
    check(assert_type(selector.base_dir, str), str)
    bytes_selector = fs.FileSelector(str(tmp_path).encode(), recursive=True)
    check(assert_type(bytes_selector.base_dir, str), str)
    infos_sel = local.get_file_info(selector)
    check(assert_type(infos_sel, list[fs.FileInfo]), list)
    infos_list = local.get_file_info([file_path])
    check(assert_type(infos_list, list[fs.FileInfo]), list)
    infos_tuple = local.get_file_info((file_path,))
    check(assert_type(infos_tuple, list[fs.FileInfo]), list)

    subdir = str(tmp_path / "sub")
    local.create_dir(subdir, recursive=True)
    copied = str(tmp_path / "sub" / "copy.bin")
    moved = str(tmp_path / "sub" / "moved.bin")
    local.copy_file(file_path, copied)
    local.move(copied, moved)
    local.delete_file(moved)
    local.delete_dir_contents(subdir, missing_dir_ok=True)
    local.delete_dir(subdir)
    check(assert_type(local.normalize_path(file_path), str), str)

    sub = fs.SubTreeFileSystem(str(tmp_path), local)
    check(assert_type(sub, fs.SubTreeFileSystem), fs.SubTreeFileSystem)
    check(assert_type(sub.base_path, str), str)
    check(assert_type(sub.base_fs, fs.FileSystem), fs.FileSystem)

    resolved_fs, resolved_path = fs.FileSystem.from_uri(tmp_path.as_uri())
    check(assert_type(resolved_fs, fs.FileSystem), fs.FileSystem)
    check(assert_type(resolved_path, str), str)

    resolved_fs2, resolved_path2 = fs.FileSystem.from_uri(tmp_path)
    check(assert_type(resolved_fs2, fs.FileSystem), fs.FileSystem)
    check(assert_type(resolved_path2, str), str)

    dest_file = tmp_path / "copied.bin"
    fs.copy_files(Path(file_path), dest_file)
    fs.copy_files(
        file_path,
        "copied2.bin",
        source_filesystem=local,
        destination_filesystem=tmp_path.as_uri(),
    )

    ensured = fs._ensure_filesystem(tmp_path.as_uri())
    check(assert_type(ensured, fs.FileSystem), fs.FileSystem)

    r_fs, r_path = fs._resolve_filesystem_and_path(tmp_path)
    check(assert_type(r_fs, fs.FileSystem), fs.FileSystem)
    check(assert_type(r_path, str), str)

    buf = io.BytesIO(b"abc")
    resolved_buf = fs._resolve_filesystem_and_path(buf)
    check(
        assert_type(
            resolved_buf, tuple[fs.FileSystem, str] | tuple[None, io.BytesIO]
        ),
        tuple,
    )

    def _resolve_union(
        source: Path | io.BytesIO, maybe_fs: fs.FileSystem | None
    ) -> tuple[fs.FileSystem, str] | tuple[None, Path | io.BytesIO]:
        return fs._resolve_filesystem_and_path(source, maybe_fs)

    r_u_fs, r_u_path = _resolve_union(tmp_path, local)
    check(assert_type(r_u_fs, fs.FileSystem | None), fs.FileSystem)
    check(assert_type(r_u_path, str | Path | io.BytesIO), str)


def test_mock_and_py_filesystem() -> None:
    mock = fs._MockFileSystem(dt.datetime.now(dt.timezone.utc))
    check(assert_type(mock, fs._MockFileSystem), fs._MockFileSystem)

    handler = _MinimalHandler(mock)
    pyfs = fs.PyFileSystem(handler)
    check(assert_type(pyfs, fs.PyFileSystem), fs.PyFileSystem)
    check(assert_type(pyfs.handler, fs.FileSystemHandler), fs.FileSystemHandler)
    check(assert_type(pyfs.type_name, str), str)


def test_fsspec_handler() -> None:
    fsspec = pytest.importorskip("fsspec")
    mem_fs = fsspec.filesystem("memory")
    handler = fs.FSSpecHandler(mem_fs)
    check(assert_type(handler, fs.FSSpecHandler), fs.FSSpecHandler)
    pyfs = fs.PyFileSystem(handler)
    check(assert_type(pyfs, fs.PyFileSystem), fs.PyFileSystem)
    check(assert_type(handler.get_type_name(), str), str)

    handler.create_dir("sub", recursive=True)
    with handler.open_output_stream("sub/test.bin", metadata={}) as out:
        check(assert_type(out, pa.NativeFile), pa.NativeFile)
        out.write(b"data")
    with handler.open_append_stream(
        "sub/test.bin", metadata=pa.KeyValueMetadata({"k": "v"})
    ) as app:
        check(assert_type(app, pa.NativeFile), pa.NativeFile)
        app.write(b"!")
    handler.delete_dir_contents("sub")

    if TYPE_CHECKING:
        _: Hashable = handler  # type: ignore[assignment]  # ty: ignore[invalid-assignment]  # noqa: E501


def test_proxy_handler(tmp_path: Path) -> None:
    handler = ProxyHandler(fs.LocalFileSystem())
    path = str(tmp_path / "test.bin")
    with handler.open_output_stream(path, None) as out:
        check(assert_type(out, pa.NativeFile), pa.NativeFile)
        out.write(b"data")
    with handler.open_append_stream(path, None) as app:
        check(assert_type(app, pa.NativeFile), pa.NativeFile)
        app.write(b"!")
    with handler.open_input_stream(path) as stream:
        check(assert_type(stream, pa.NativeFile), pa.NativeFile)
    with handler.open_input_file(path) as file:
        check(assert_type(file, pa.NativeFile), pa.NativeFile)
    infos = handler.get_file_info([path])
    check(assert_type(infos, list[fs.FileInfo]), list)
    check(infos[0], fs.FileInfo)


def test_filesystem_uri(tmp_path: Path) -> None:
    check(assert_type(_filesystem_uri(str(tmp_path)), str), str)
    check(assert_type(_filesystem_uri(tmp_path), str), str)


def test_s3_filesystem() -> None:
    pytest.importorskip("pyarrow._s3fs")

    metadata: dict[str, str] = {"Content-Type": "text/plain"}
    proxy_opts = {"scheme": "http", "host": "localhost", "port": 8080}
    retry = fs.AwsStandardS3RetryStrategy(max_attempts=5)
    check(assert_type(retry, fs.AwsStandardS3RetryStrategy),
          fs.AwsStandardS3RetryStrategy)
    check(assert_type(fs.AwsDefaultS3RetryStrategy(),
                      fs.AwsDefaultS3RetryStrategy),
          fs.AwsDefaultS3RetryStrategy)
    check(assert_type(fs.S3LogLevel(2), fs.S3LogLevel), fs.S3LogLevel)

    s3 = fs.S3FileSystem(
        anonymous=True,
        region="us-east-1",
        scheme=None,
        default_metadata=metadata,
        proxy_options=proxy_opts,
        retry_strategy=retry,
    )
    check(assert_type(s3, fs.S3FileSystem), fs.S3FileSystem)
    check(assert_type(s3.region, str), str)

    s3_uri_proxy = fs.S3FileSystem(
        anonymous=True,
        region="us-east-1",
        proxy_options="http://localhost:8080",
    )
    check(assert_type(s3_uri_proxy, fs.S3FileSystem), fs.S3FileSystem)

    if TYPE_CHECKING:
        fs.initialize_s3(fs.S3LogLevel.Error, num_event_loop_threads=2)
        assert_type(fs.resolve_s3_region("bucket"), str)


def test_gcs_filesystem() -> None:
    pytest.importorskip("pyarrow._gcsfs")

    metadata: dict[bytes, bytes] = {b"Content-Type": b"text/plain"}
    gcs = fs.GcsFileSystem(
        anonymous=True,
        scheme=None,
        default_metadata=metadata,
        retry_time_limit=dt.timedelta(seconds=10),
    )
    check(assert_type(gcs, fs.GcsFileSystem), fs.GcsFileSystem)
    check(assert_type(gcs.default_bucket_location, str), str)
    check(assert_type(gcs.project_id, str | None), type(None))

    gcs_proj = fs.GcsFileSystem(anonymous=True, project_id="test-project")
    check(assert_type(gcs_proj.project_id, str | None), str)


def test_azure_filesystem() -> None:
    pytest.importorskip("pyarrow._azurefs")

    azure = fs.AzureFileSystem(
        "myaccount",
        blob_storage_scheme=None,
        dfs_storage_scheme="https",
    )
    check(assert_type(azure, fs.AzureFileSystem), fs.AzureFileSystem)


def test_hadoop_filesystem() -> None:
    if TYPE_CHECKING:
        extra_conf: dict[str, str] = {"k": "v"}
        hdfs = fs.HadoopFileSystem(
            "localhost",
            8020,
            kerb_ticket=Path("/tmp/ticket"),
            extra_conf=extra_conf,
        )
        assert_type(hdfs, fs.HadoopFileSystem)
        assert_type(
            fs.HadoopFileSystem.from_uri("hdfs://localhost:8020"),
            fs.HadoopFileSystem,
        )


def test_invalid_usage() -> None:
    local = fs.LocalFileSystem()
    if TYPE_CHECKING:
        fs.FileSelector(123)  # type: ignore[arg-type]
        local.equals(None)  # type: ignore[arg-type]
        local.equals("local")  # type: ignore[arg-type]
        fs.PyFileSystem(None)  # type: ignore[arg-type]

        # FileSystem defines __eq__ without __hash__
        _: Hashable = local  # type: ignore[assignment]  # ty: ignore[invalid-assignment]  # noqa: E501

        # Required arguments and keyword-only enforcement
        fs.AzureFileSystem()  # type: ignore[call-arg]  # ty: ignore[missing-argument]  # noqa: E501
        fs.AzureFileSystem("acct", "key")  # type: ignore[call-arg]  # ty: ignore[too-many-positional-arguments]  # noqa: E501
        fs.HadoopFileSystem()  # type: ignore[call-arg]  # ty: ignore[missing-argument]  # noqa: E501
        fs.HadoopFileSystem.from_uri(3)  # type: ignore[arg-type]

        # S3FileSystem rejects tuples, non-dict mappings, invalid metadata, schemes
        # and the base retry strategy
        fs.S3FileSystem(
            proxy_options=("http", "localhost", 9090)  # type: ignore[arg-type]
        )
        fs.S3FileSystem(
            proxy_options=MappingProxyType(  # type: ignore[arg-type]
                {"scheme": "http", "host": "localhost", "port": 8080}
            )
        )
        fs.S3FileSystem(
            default_metadata=["foo", "bar"]  # type: ignore[list-item]
        )
        fs.S3FileSystem(scheme="ftp")  # type: ignore[arg-type]
        fs.S3FileSystem(
            retry_strategy=fs.S3RetryStrategy()  # type: ignore[arg-type]
        )
