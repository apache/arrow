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

from collections.abc import Hashable
from typing import TYPE_CHECKING, Any

import pytest

import pyarrow as pa
import pyarrow.interchange as interchange
import pyarrow.util as pa_util

from _check import assert_type, check


def test_cuda() -> None:
    # The cuda calls need a CUDA-enabled build and a GPU, so these checks are
    # static only.
    if TYPE_CHECKING:
        import pyarrow.cuda as cuda

        class _DeviceArray:
            @property
            def __cuda_array_interface__(self) -> dict[str, Any]:
                return {}

        def _use(
            ctx: cuda.Context,
            cbuf: cuda.CudaBuffer,
            writer: cuda.BufferWriter,
            schema: pa.Schema,
        ) -> None:
            assert_type(ctx.buffer_from_data(memoryview(b"data")), cuda.CudaBuffer)
            assert_type(ctx.foreign_buffer(0, 0, base=object()), cuda.CudaBuffer)
            assert_type(cbuf.copy_from_host(bytearray(b"data")), int)
            writer.writeat(0, b"data")
            assert_type(writer.seek(0), int)
            assert_type(ctx.buffer_from_object(cbuf), cuda.CudaBuffer)
            assert_type(ctx.buffer_from_object(_DeviceArray()), cuda.CudaBuffer)
            assert_type(cuda.read_record_batch(cbuf, schema), pa.RecordBatch)

            ctx.buffer_from_data([1, 2, 3])  # type: ignore[arg-type]
            cbuf.copy_from_host([1, 2, 3])  # type: ignore[arg-type]
            writer.writeat(0, [1, 2, 3])  # type: ignore[arg-type]
            ctx.buffer_from_object([1, 2, 3])  # type: ignore[arg-type]
            cuda.read_record_batch(pa.py_buffer(b""), schema)  # type: ignore[arg-type]


def test_flight() -> None:
    pytest.importorskip("pyarrow._flight")
    import pyarrow.flight as flight

    options = flight.FlightCallOptions(headers=((k, v) for k, v in [("k", b"v")]))
    check(assert_type(options.headers, list[tuple[bytes, bytes]]), list)
    error = flight.FlightError("message", extra_info="info")
    check(assert_type(error.extra_info, bytes), bytes)

    action = flight.Action("type", memoryview(b"body"))
    check(assert_type(flight.Action.deserialize(action.serialize()), flight.Action),
          flight.Action)
    action_type = flight.ActionType("type", "description")
    check(assert_type(action_type.make_action(b"body"), flight.Action), flight.Action)
    result = flight.Result(bytearray(b"body"))
    check(assert_type(flight.Result.deserialize(result.serialize()), flight.Result),
          flight.Result)
    auth = flight.BasicAuth("user", "password")
    check(assert_type(auth.serialize(), bytes), bytes)
    check(assert_type(flight.BasicAuth.deserialize(auth.serialize()), flight.BasicAuth),
          flight.BasicAuth)

    descriptor = flight.FlightDescriptor.for_command("command")
    check(assert_type(flight.FlightDescriptor.deserialize(descriptor.serialize()),
                      flight.FlightDescriptor), flight.FlightDescriptor)
    ticket = flight.Ticket("ticket")
    check(assert_type(ticket.ticket, bytes), bytes)
    check(assert_type(flight.Ticket.deserialize(ticket.serialize()), flight.Ticket),
          flight.Ticket)
    location = flight.Location("grpc://localhost:1234")
    check(assert_type(location.uri, bytes), bytes)

    endpoint = flight.FlightEndpoint(ticket, iter(["grpc://localhost:1234"]))
    check(assert_type(endpoint.expiration_time, pa.TimestampScalar | None), type(None))
    check(assert_type(endpoint.app_metadata, bytes), bytes)
    check(assert_type(flight.FlightEndpoint.deserialize(endpoint.serialize()),
                      flight.FlightEndpoint), flight.FlightEndpoint)
    timed_endpoint = flight.FlightEndpoint(
        ticket, [], expiration_time=pa.scalar(0, pa.timestamp("ns"))
    )
    check(assert_type(timed_endpoint.expiration_time, pa.TimestampScalar | None),
          pa.TimestampScalar)

    schema = pa.schema([("a", pa.int64())])
    schema_result = flight.SchemaResult(schema)
    check(assert_type(flight.SchemaResult.deserialize(schema_result.serialize()),
                      flight.SchemaResult), flight.SchemaResult)
    info = flight.FlightInfo(schema, descriptor, iter([endpoint]))
    check(assert_type(info.app_metadata, bytes), bytes)
    check(assert_type(flight.FlightInfo.deserialize(info.serialize()),
                      flight.FlightInfo), flight.FlightInfo)

    with flight.FlightClient(b"grpc://localhost:1234") as client:
        check(assert_type(client, flight.FlightClient), flight.FlightClient)
    with flight.FlightClient((b"localhost", 1234)) as client:
        check(assert_type(client, flight.FlightClient), flight.FlightClient)
    with flight.FlightClient(
        "grpc://localhost:1234",
        generic_options=[(b"grpc.primary_user_agent", b"test")],
    ) as client:
        check(assert_type(client, flight.FlightClient), flight.FlightClient)
    with flight.connect(b"grpc://localhost:1234") as client:
        check(assert_type(client, flight.FlightClient), flight.FlightClient)
    with flight.connect((b"localhost", 1234)) as client:
        check(assert_type(client, flight.FlightClient), flight.FlightClient)

    # Mapping keys are invariant, so overrides returning str or bytes keys only
    # must be accepted too.
    class _ClientMiddleware(flight.ClientMiddleware):
        def sending_headers(self) -> dict[str, str]:
            return {"key": "value"}

    class _ServerMiddleware(flight.ServerMiddleware):
        def sending_headers(self) -> dict[bytes, list[bytes]]:
            return {b"key": [b"value"]}

    check(_ClientMiddleware().sending_headers(), dict)
    check(_ServerMiddleware().sending_headers(), dict)

    # Variables of a narrower list or dict type must be accepted too.
    class _ServerMiddlewareFactory(flight.ServerMiddlewareFactory):
        pass

    certificates: list[tuple[bytes, bytes]] = []
    factories = {"key": _ServerMiddlewareFactory()}
    with flight.FlightServerBase(
        "grpc://localhost:0", tls_certificates=certificates, middleware=factories
    ) as server:
        check(assert_type(server, flight.FlightServerBase), flight.FlightServerBase)

    if TYPE_CHECKING:
        # --- Valid usage ---
        # These calls need a running server, so the checks are static only.
        def _write(writer: flight.FlightStreamWriter) -> None:
            writer.write_metadata(memoryview(b"metadata"))

        batch = pa.record_batch([[1]], names=["a"])
        flight.GeneratorStream(schema, [(batch, None), (batch, b"meta")])

        # b"cert" isn't a real certificate, so this call can't run.
        flight.connect(
            "grpc://localhost:1234",
            tls_root_certs=b"cert",
            disable_server_verification=None,
            middleware=(),
            generic_options=((k, v) for k, v in [("key", 1)]),
        )

        # --- Invalid usage ---
        flight.CertKeyPair(cert=None, key=b"key")  # type: ignore[arg-type]
        flight.FlightError("message", extra_info=None)  # type: ignore[arg-type]
        flight.Action("type", None)  # type: ignore[arg-type]
        flight.BasicAuth.deserialize("serialized")  # type: ignore[arg-type]
        _: Hashable = flight.Ticket(b"ticket")  # type: ignore[assignment]  # ty: ignore[invalid-assignment]  # noqa: E501
        flight.RecordBatchStream(None)  # type: ignore[arg-type]


def test_interchange() -> None:
    table = pa.table({"a": [1, 2, 3], "b": ["x", "y", "z"]})
    df_obj = table.__dataframe__()
    roundtripped = interchange.from_dataframe(df_obj)
    check(assert_type(roundtripped, pa.Table), pa.Table)


def test_pandas_compat() -> None:
    pytest.importorskip("pandas")
    import numpy as np
    import pandas as pd

    import pyarrow.pandas_compat as pandas_compat

    series = pd.Series([1, 2, 3])
    index = pd.Index([1, 2, 3])
    check(assert_type(pandas_compat.get_logical_type_from_numpy(series), str), str)
    check(assert_type(pandas_compat.get_logical_type_from_numpy(index), str), str)
    dtype_from_series, _ = pandas_compat.get_extension_dtype_info(series)
    check(assert_type(dtype_from_series, str), str)
    dtype_from_index, _ = pandas_compat.get_extension_dtype_info(index)
    check(assert_type(dtype_from_index, str), str)
    numpy_type_map = pandas_compat.get_numpy_logical_type_map()
    check(
        assert_type(numpy_type_map, dict[type[np.generic] | str, str]), dict
    )
    check(assert_type(numpy_type_map["datetime64[D]"], str), str)

    df = pd.DataFrame({"a": [1, 2, 3]})
    _, inferred_schema, _ = pandas_compat.dataframe_to_arrays(df, None, False)
    check(assert_type(inferred_schema, pa.Schema), pa.Schema)
    arrays, _, _ = pandas_compat.dataframe_to_arrays(
        df, inferred_schema, False, nthreads=None
    )
    check(assert_type(arrays, list[pa.Array | pa.ChunkedArray]), list)

    int_df = pd.DataFrame({0: [1, 2, 3], 1: [4, 5, 6]})
    names, _, _ = pandas_compat.dataframe_to_types(int_df, False, columns=iter([0]))
    check(assert_type(names, list[str]), list)
    arrays, _, _ = pandas_compat.dataframe_to_arrays(
        int_df, None, False, columns=iter([0])
    )
    check(assert_type(arrays, list[pa.Array | pa.ChunkedArray]), list)
    # Arrow-backed columns with more than one chunk stay chunked
    chunked_df = pd.DataFrame(
        {"a": pd.arrays.ArrowExtensionArray(pa.chunked_array([[1, 2], [3]]))}
    )
    arrays, _, _ = pandas_compat.dataframe_to_arrays(chunked_df, None, False)
    check(assert_type(arrays[0], pa.Array | pa.ChunkedArray), pa.ChunkedArray)
    metadata = pandas_compat.construct_metadata(
        columns_to_convert=(df["a"],),
        df=df,
        column_names=("a",),
        index_levels=(),
        index_descriptors=(),
        preserve_index=False,
        types=(pa.int64(),),
        column_field_names=("a",),
    )
    check(assert_type(metadata, dict[bytes, bytes]), dict)

    if TYPE_CHECKING:
        pandas_compat.get_logical_type_from_numpy([1, 2, 3])  # type: ignore[arg-type]
        pandas_compat.get_extension_dtype_info([1, 2, 3])  # type: ignore[arg-type]


def test_substrait() -> None:
    pytest.importorskip("pyarrow.substrait")
    import pyarrow.compute as pc
    import pyarrow.substrait as substrait

    schema = pa.schema([("a", pa.int64())])
    substrait_schema = substrait.serialize_schema(schema)
    check(assert_type(substrait_schema.schema, memoryview), memoryview)
    check(assert_type(substrait_schema.expression, memoryview), memoryview)
    from_namedstruct = substrait.deserialize_schema(substrait_schema.schema)
    check(assert_type(from_namedstruct, pa.Schema), pa.Schema)
    from_schema = substrait.deserialize_schema(substrait_schema)
    check(assert_type(from_schema, pa.Schema), pa.Schema)
    serialized = substrait.serialize_expressions((pc.field("a"),), ("a",), schema)
    check(assert_type(serialized, memoryview), memoryview)

    bound = substrait.BoundExpressions.from_substrait(serialized)
    check(assert_type(bound, substrait.BoundExpressions), substrait.BoundExpressions)
    deserialized = substrait.deserialize_expressions(serialized)
    check(
        assert_type(deserialized, substrait.BoundExpressions),
        substrait.BoundExpressions,
    )

    if TYPE_CHECKING:
        assert_type(substrait.run_query(b""), pa.RecordBatchReader)
        assert_type(substrait.run_query(memoryview(b"")), pa.RecordBatchReader)
        substrait.serialize_expressions(
            (expr for expr in [pc.field("a")]),  # type: ignore[arg-type]
            ["a"],
            schema,
        )
        substrait.serialize_expressions(
            {pc.field("a")}, ["a"], schema)  # type: ignore[arg-type]
        substrait.BoundExpressions.from_substrait("plan")  # type: ignore[arg-type]


def test_util() -> None:
    check(assert_type(pa_util.product(iter([2, 3])), int), int)
    span = pa_util.get_contiguous_span([2, 3], [24, 8], 8)
    check(assert_type(span, tuple[int, int]), tuple)
    span_without_strides = pa_util.get_contiguous_span([2, 3], None, 8)
    check(assert_type(span_without_strides, tuple[int, int]), tuple)
    check(assert_type(pa_util.guid(), str), str)
