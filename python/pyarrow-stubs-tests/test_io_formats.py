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

import io
from collections.abc import Generator, Hashable
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO

import pytest
import pyarrow as pa
import pyarrow._feather as _feather
import pyarrow._json as _json
import pyarrow.csv as csv
import pyarrow.feather as feather
import pyarrow.fs as fs
import pyarrow.ipc as ipc
import pyarrow.json as pa_json
from pyarrow.lib import DEFAULT_BUFFER_SIZE

from _check import assert_type, check


def test_io_buffers_and_streams() -> None:
    check(assert_type(DEFAULT_BUFFER_SIZE, int), int)

    buf = pa.allocate_buffer(8)
    check(assert_type(buf, pa.Buffer), pa.Buffer)
    check(assert_type(buf.size, int), int)
    check(assert_type(buf.to_pybytes(), bytes), bytes)
    check(assert_type(buf.slice(0, 4), pa.Buffer), pa.Buffer)

    rbuf = pa.allocate_buffer(8, resizable=True)
    check(assert_type(rbuf, pa.ResizableBuffer), pa.ResizableBuffer)
    rbuf.resize(16)
    check(assert_type(buf.equals(rbuf), bool), bool)

    check(assert_type(pa.allocate_buffer(8, None, True), pa.ResizableBuffer),
          pa.ResizableBuffer)

    src = pa.py_buffer(b"abc")
    fbuf = pa.foreign_buffer(src.address, src.size, base=src)
    check(assert_type(fbuf, pa.Buffer), pa.Buffer)

    sink = pa.BufferOutputStream()
    sink.write(b"hello")
    out = sink.getvalue()
    check(assert_type(out, pa.Buffer), pa.Buffer)

    reader = pa.BufferReader(out)
    check(assert_type(reader.read(), bytes), bytes)
    check(assert_type(reader.metadata(), dict[str, bytes]), dict)

    cache_options = pa.CacheOptions(lazy=None, prefetch_limit=None)
    check(assert_type(cache_options, pa.CacheOptions), pa.CacheOptions)
    check(assert_type(cache_options.lazy, bool), bool)
    check(assert_type(cache_options.prefetch_limit, int), int)
    check(
        assert_type(pa.CacheOptions.from_network_metrics(100, 50),
                    pa.CacheOptions),
        pa.CacheOptions,
    )

    check(assert_type(pa.Codec.supports_compression_level("gzip"), bool), bool)
    # None for codecs without levels, such as snappy
    check(assert_type(pa.Codec("gzip").compression_level, int | None), int)

    compressed_buf = pa.compress(b"hello world", codec="gzip")
    check(assert_type(compressed_buf, pa.Buffer), pa.Buffer)
    compressed_bytes = pa.compress(b"hello world", codec="gzip", asbytes=True)
    check(assert_type(compressed_bytes, bytes), bytes)
    decompressed = pa.decompress(
        compressed_bytes, decompressed_size=11, codec="gzip", asbytes=True
    )
    check(assert_type(decompressed, bytes), bytes)

    stream = pa.input_stream(memoryview(b"abc"), compression=None)
    check(assert_type(stream, pa.NativeFile), pa.NativeFile)
    # Codec names are case-insensitive
    gzip_stream = pa.input_stream(memoryview(b"abc"), compression="GZIP")
    check(assert_type(gzip_stream, pa.NativeFile), pa.NativeFile)
    # NativeFile sources are passed through
    check(assert_type(pa.input_stream(pa.BufferReader(b"abc")), pa.NativeFile),
          pa.NativeFile)
    check(assert_type(pa.output_stream(pa.BufferOutputStream()), pa.NativeFile),
          pa.NativeFile)


def test_buffer_protocol_inputs() -> None:
    sink = pa.BufferOutputStream()
    check(assert_type(sink.write(memoryview(b"ab")), int), int)
    check(assert_type(sink.write(pa.py_buffer(b"cd")), int), int)

    reader = pa.BufferReader(b"hello world")
    check(assert_type(reader.readinto(bytearray(2)), int), int)
    check(assert_type(reader.readinto(memoryview(bytearray(2))), int), int)
    check(assert_type(reader.readinto(pa.allocate_buffer(2)), int), int)

    sink = pa.BufferOutputStream()
    assert_type(sink.writelines(
        [b"ab", bytearray(b"cd"), memoryview(b"ef"), pa.py_buffer(b"gh")]
    ), None)

    stream = pa.TransformInputStream(
        pa.BufferReader(b"abc"), lambda buf: buf.to_pybytes().upper()
    )
    check(assert_type(stream.read(), bytes), bytes)


class _BytesStream:
    def __init__(self, data: bytes = b"") -> None:
        self.data = data

    def read(self, size: int = -1, /) -> bytes:
        data, self.data = self.data, b""
        return data

    def write(self, data: bytes, /) -> int:
        self.data += data
        return len(data)


class _ClosableBytesStream(_BytesStream):
    closed = False

    def close(self) -> bool:
        self.closed = True
        return True


def test_download_upload() -> None:
    # File objects
    dest = io.BytesIO()
    assert_type(pa.BufferReader(b"abc").download(dest), None)
    assert_type(pa.BufferOutputStream().upload(io.BytesIO(b"abc")), None)

    # Other objects with read and write methods
    stream = _BytesStream()
    assert_type(pa.BufferReader(b"abc").download(stream), None)
    sink = pa.BufferOutputStream()
    assert_type(sink.upload(_BytesStream(b"abc")), None)

    closable = _ClosableBytesStream(b"abc")
    check(assert_type(pa.input_stream(closable), pa.NativeFile), pa.NativeFile)
    check(assert_type(pa.output_stream(closable), pa.NativeFile), pa.NativeFile)


def test_binary_io() -> None:
    # typing.BinaryIO is not a subclass of io.IOBase
    stream: BinaryIO = io.BytesIO(b"abc")
    check(assert_type(pa.input_stream(stream), pa.NativeFile), pa.NativeFile)
    csv_stream: BinaryIO = io.BytesIO(b"a,b\n1,2\n")
    check(assert_type(csv.read_csv(csv_stream), pa.Table), pa.Table)


def test_os_file(tmp_path: Path) -> None:
    path = tmp_path / "data.bin"
    path.write_bytes(b"abc")
    # Files are opened for reading by default
    with pa.OSFile(str(path)) as f:
        check(assert_type(f.read(), bytes), bytes)
    # Paths can also be given as bytes
    with pa.OSFile(str(path).encode()) as f:
        check(assert_type(f.read(), bytes), bytes)


def test_ipc() -> None:
    batch = pa.record_batch([pa.array([1, 2])], names=["a"])
    sink = pa.BufferOutputStream()
    opts = ipc.IpcWriteOptions(compression="zstd")
    check(assert_type(opts.metadata_version, ipc.MetadataVersion),
          ipc.MetadataVersion)
    check(assert_type(opts.compression, str | None), str)
    # Codec names are case-insensitive
    opts.compression = "LZ4"
    with ipc.new_stream(sink, batch.schema, options=opts) as writer:
        writer.write_batch(batch)
    buf = sink.getvalue()

    read_opts = ipc.IpcReadOptions(included_fields=[0])
    check(assert_type(read_opts.included_fields, list[int]), list)
    with ipc.open_stream(buf, options=read_opts) as reader:
        check(assert_type(reader.schema, pa.Schema), pa.Schema)
        table = reader.read_all()
        check(assert_type(table, pa.Table), pa.Table)

    # File footer metadata is read back as a dict of bytes
    sink = pa.BufferOutputStream()
    with ipc.new_file(sink, batch.schema, metadata={b"k": b"v"}) as writer:
        writer.write_batch(batch)
    with ipc.open_file(sink.getvalue()) as file_reader:
        metadata = file_reader.metadata
        check(assert_type(metadata, dict[bytes, bytes] | None), dict)

    # Any object with __arrow_c_stream__
    check(assert_type(pa.RecordBatchReader.from_stream(table), pa.RecordBatchReader),
          pa.RecordBatchReader)

    if TYPE_CHECKING:
        pa.RecordBatchReader.from_stream([1, 2])  # type: ignore[arg-type]
        ipc.open_stream(1)  # type: ignore[arg-type]
        read_opts.included_fields = None  # type: ignore[assignment]  # ty: ignore[invalid-assignment]  # noqa: E501


def test_ipc_paths(tmp_path: Path) -> None:
    # Sources and sinks also accept paths, as str or os.PathLike
    path = tmp_path / "data.arrow"
    batch = pa.record_batch([pa.array([1, 2])], names=["a"])
    with ipc.new_file(path, batch.schema) as writer:
        writer.write_batch(batch)
    check(assert_type(ipc.open_file(str(path)), ipc.RecordBatchFileReader),
          ipc.RecordBatchFileReader)
    check(assert_type(ipc.RecordBatchFileReader(path), ipc.RecordBatchFileReader),
          ipc.RecordBatchFileReader)

    stream_path = tmp_path / "data.arrows"
    with ipc.new_stream(stream_path, batch.schema) as writer:
        writer.write_batch(batch)
    check(assert_type(ipc.MessageReader.open_stream(stream_path), ipc.MessageReader),
          ipc.MessageReader)

    # read_schema accepts file paths
    check(assert_type(ipc.read_schema(stream_path), pa.Schema), pa.Schema)


def test_deserialize_pandas() -> None:
    pytest.importorskip("pandas")
    import pandas as pd

    buf = ipc.serialize_pandas(pd.DataFrame({"a": [1, 2]}))
    # Any buffer-protocol object, such as bytes
    df = ipc.deserialize_pandas(buf.to_pybytes())
    check(assert_type(df, pd.DataFrame), pd.DataFrame)


def test_csv_and_json() -> None:
    read_opts = csv.ReadOptions(use_threads=False)
    parse_opts = csv.ParseOptions(delimiter=",")
    convert_opts = csv.ConvertOptions(check_utf8=True)
    table = csv.read_csv(
        pa.py_buffer(b"a,b\n1,2\n"),
        read_options=read_opts,
        parse_options=parse_opts,
        convert_options=convert_opts,
    )
    check(assert_type(table, pa.Table), pa.Table)

    # Setters accept any iterable, getters return lists and dicts
    convert_opts.include_columns = (name for name in ["a", "b"])
    convert_opts.column_types = pa.schema([("a", pa.int64())])
    convert_opts.timestamp_parsers = [csv.ISO8601, "%Y-%m-%d"]
    check(assert_type(convert_opts.include_columns, list[str]), list)
    check(assert_type(convert_opts.column_types, dict[str, pa.DataType]), dict)
    # Data types can also be given by name
    convert_opts.column_types = {"a": "int64"}
    convert_opts.default_column_type = "string"
    check(assert_type(convert_opts.default_column_type, pa.DataType | None),
          pa.DataType)

    if TYPE_CHECKING:
        read_opts.column_names = [1, 2]  # type: ignore[list-item]  # ty: ignore[invalid-assignment]  # noqa: E501
        # Options are keyword-only
        csv.ConvertOptions(True)  # type: ignore[call-arg]  # ty: ignore[too-many-positional-arguments]  # noqa: E501
        _: Hashable = read_opts  # type: ignore[assignment]  # ty: ignore[invalid-assignment]  # noqa: E501

    jtable = pa_json.read_json(pa.py_buffer(b'{"a": 1}\n{"a": 2}\n'))
    check(assert_type(jtable, pa.Table), pa.Table)

    # The readers also take a NativeFile
    check(assert_type(csv.read_csv(pa.BufferReader(b"a,b\n1,2\n")), pa.Table),
          pa.Table)
    check(assert_type(csv.open_csv(pa.BufferReader(b"a,b\n1,2\n")),
                      csv.CSVStreamingReader), csv.CSVStreamingReader)
    check(assert_type(pa_json.read_json(pa.BufferReader(b'{"a": 1}\n')), pa.Table),
          pa.Table)
    check(assert_type(pa_json.open_json(pa.BufferReader(b'{"a": 1}\n')),
                      _json.JSONStreamingReader), _json.JSONStreamingReader)

    json_parse_opts = pa_json.ParseOptions()
    check(assert_type(json_parse_opts.explicit_schema, pa.Schema | None), type(None))

    if TYPE_CHECKING:
        pa_json.ParseOptions(unexpected_field_behavior="foo")  # type: ignore[arg-type]


def test_feather() -> None:
    table = pa.table({"a": [1, 2]})
    sink = pa.BufferOutputStream()
    feather.write_feather(table, sink)
    read_back = feather.read_table(pa.BufferReader(sink.getvalue()))
    check(assert_type(read_back, pa.Table), pa.Table)
    # Columns are selected by names or by indices
    by_index = feather.read_table(pa.BufferReader(sink.getvalue()), columns=[0])
    check(assert_type(by_index, pa.Table), pa.Table)

    reader = _feather.FeatherReader(
        pa.BufferReader(sink.getvalue()), use_memory_map=False, use_threads=True
    )
    check(assert_type(reader.version, int), int)
    # Paths can be given as a list or a tuple
    dataset = feather.FeatherDataset(("a.feather", "b.feather"))
    check(assert_type(dataset.paths, list[str] | tuple[str, ...]), tuple)

    if TYPE_CHECKING:
        feather.read_table(sink.getvalue(), columns=["a", 0])  # type: ignore[arg-type]
        feather.write_feather(table, sink, compression="snappy")  # type: ignore[arg-type]  # noqa: E501
        _feather.FeatherReader(sink.getvalue())  # type: ignore[call-arg]  # ty: ignore[missing-argument]  # noqa: E501
        feather.FeatherDataset("data.feather")  # type: ignore[arg-type]


def test_orc(tmp_path: Path) -> None:
    pytest.importorskip("pyarrow.orc")
    from pyarrow import orc

    table = pa.table({"a": [1, 2]})
    sink = io.BytesIO()
    orc.write_table(table, sink)

    orc_file = orc.ORCFile(pa.py_buffer(sink.getvalue()))
    # Unknown writers are reported by their numeric ID
    check(assert_type(orc_file.writer, str | int), str)
    check(assert_type(orc_file.metadata, pa.KeyValueMetadata), pa.KeyValueMetadata)
    batches = orc_file.iter_batches()
    check(assert_type(batches, Generator[pa.RecordBatch, None, None]), Generator)
    batches.close()
    check(assert_type(orc_file.read(), pa.Table), pa.Table)

    path = tmp_path / "data.orc"
    orc.write_table(table, path)
    from_fs = orc.read_table(str(path), filesystem=fs.LocalFileSystem())
    check(assert_type(from_fs, pa.Table), pa.Table)


def test_invalid_usage() -> None:
    if TYPE_CHECKING:
        # Unlike upload/download, stream factories also require close and closed.
        pa.input_stream(_BytesStream())  # type: ignore[arg-type]
        pa.output_stream(_BytesStream())  # type: ignore[arg-type]
        # Buffer defines __eq__ without __hash__
        _: Hashable = pa.py_buffer(b"abc")  # type: ignore[assignment]  # ty: ignore[invalid-assignment]  # noqa: E501
        # str doesn't support the buffer protocol
        pa.BufferOutputStream().write("text")  # type: ignore[arg-type]
        pa.BufferReader(b"abc").readinto("text")  # type: ignore[arg-type]
        pa.BufferOutputStream().writelines(["text"])  # type: ignore[list-item]

        def to_str(buf: pa.Buffer) -> str:
            return "text"

        stream = pa.BufferReader(b"abc")
        pa.TransformInputStream(stream, to_str)  # type: ignore[arg-type]
        pa.allocate_buffer("not an int")  # type: ignore[call-overload]
