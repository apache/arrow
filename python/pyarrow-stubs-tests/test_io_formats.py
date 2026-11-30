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

from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.csv as csv
import pyarrow.feather as feather
import pyarrow.ipc as ipc
import pyarrow.json as pa_json

from _check import assert_type, check


def test_io_buffers_and_streams() -> None:
    buf = pa.allocate_buffer(8)
    check(assert_type(buf, pa.Buffer), pa.Buffer)
    check(assert_type(buf.size, int), int)
    check(assert_type(buf.to_pybytes(), bytes), bytes)
    check(assert_type(buf.slice(0, 4), pa.Buffer), pa.Buffer)

    rbuf = pa.allocate_buffer(8, resizable=True)
    check(assert_type(rbuf, pa.ResizableBuffer), pa.ResizableBuffer)
    rbuf.resize(16)
    check(assert_type(buf.equals(rbuf), bool), bool)

    sink = pa.BufferOutputStream()
    sink.write(b"hello")
    out = sink.getvalue()
    check(assert_type(out, pa.Buffer), pa.Buffer)

    reader = pa.BufferReader(out)
    check(assert_type(reader.read(), bytes), bytes)

    compressed_buf = pa.compress(b"hello world", codec="gzip")
    check(assert_type(compressed_buf, pa.Buffer), pa.Buffer)
    compressed_bytes = pa.compress(b"hello world", codec="gzip", asbytes=True)
    check(assert_type(compressed_bytes, bytes), bytes)
    decompressed = pa.decompress(
        compressed_bytes, decompressed_size=11, codec="gzip", asbytes=True
    )
    check(assert_type(decompressed, bytes), bytes)


def test_ipc() -> None:
    batch = pa.record_batch([pa.array([1, 2])], names=["a"])
    sink = pa.BufferOutputStream()
    opts = ipc.IpcWriteOptions(compression="zstd")
    with ipc.new_stream(sink, batch.schema, options=opts) as writer:
        writer.write_batch(batch)
    buf = sink.getvalue()

    with ipc.open_stream(buf) as reader:
        check(assert_type(reader.schema, pa.Schema), pa.Schema)
        table = reader.read_all()
        check(assert_type(table, pa.Table), pa.Table)


def test_csv_and_json() -> None:
    read_opts = csv.ReadOptions(use_threads=False)
    parse_opts = csv.ParseOptions(delimiter=",")
    convert_opts = csv.ConvertOptions(check_utf8=True)
    table = csv.read_csv(
        pa.BufferReader(b"a,b\n1,2\n"),
        read_options=read_opts,
        parse_options=parse_opts,
        convert_options=convert_opts,
    )
    check(assert_type(table, pa.Table), pa.Table)

    jtable = pa_json.read_json(pa.BufferReader(b'{"a": 1}\n{"a": 2}\n'))
    check(assert_type(jtable, pa.Table), pa.Table)


def test_feather() -> None:
    table = pa.table({"a": [1, 2]})
    sink = pa.BufferOutputStream()
    feather.write_feather(table, sink)
    read_back = feather.read_table(pa.BufferReader(sink.getvalue()))
    check(assert_type(read_back, pa.Table), pa.Table)


def test_invalid_usage() -> None:
    if TYPE_CHECKING:
        pa.allocate_buffer("not an int")  # type: ignore[call-overload]  # ty: ignore[no-matching-overload]
        pa.compress(b"abc", codec="invalid")  # type: ignore[call-overload]  # ty: ignore[no-matching-overload]
