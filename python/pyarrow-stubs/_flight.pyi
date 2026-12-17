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
from collections.abc import Iterable, Iterator, Mapping
from typing import ClassVar, NamedTuple, Self, TypeAlias

from pyarrow._stubs_typing import SupportsPyBuffer
from pyarrow.lib import (
    ArrowCancelled,
    ArrowException,
    ArrowInvalid,
    Buffer,
    IpcReadOptions,
    IpcWriteOptions,
    ReadStats,
    RecordBatch,
    RecordBatchReader,
    Scalar,
    Schema,
    Table,
    TimestampScalar,
    _CRecordBatchWriter,
    _ReadPandasMixin,
    _Weakrefable,
)

_BufferLike: TypeAlias = Buffer | bytes | SupportsPyBuffer
_HeaderValue: TypeAlias = str | bytes | Iterable[str | bytes]
# Mapping keys are invariant, so allow single-key-type and mixed mappings.
_Headers: TypeAlias = (
    Mapping[str, _HeaderValue]
    | Mapping[bytes, _HeaderValue]
    | Mapping[str | bytes, _HeaderValue]
)

class FlightCallOptions(_Weakrefable):
    def __init__(
        self,
        timeout: float | None = None,
        write_options: IpcWriteOptions | None = None,
        headers: Iterable[tuple[str | bytes, str | bytes]] | None = None,
        read_options: IpcReadOptions | None = None,
    ) -> None: ...
    @property
    def timeout(self) -> float: ...
    @property
    def headers(self) -> list[tuple[bytes, bytes]]: ...
    @property
    def read_options(self) -> IpcReadOptions: ...
    @property
    def write_options(self) -> IpcWriteOptions: ...

class CertKeyPair(NamedTuple):
    cert: str | bytes
    key: str | bytes

class FlightError(Exception):
    extra_info: bytes
    def __init__(self, message: str = "", extra_info: str | bytes = b"") -> None: ...

class FlightInternalError(FlightError, ArrowException): ...
class FlightTimedOutError(FlightError, ArrowException): ...
class FlightCancelledError(FlightError, ArrowCancelled): ...
class FlightServerError(FlightError, ArrowException): ...
class FlightUnauthenticatedError(FlightError, ArrowException): ...
class FlightUnauthorizedError(FlightError, ArrowException): ...
class FlightUnavailableError(FlightError, ArrowException): ...

class FlightWriteSizeExceededError(ArrowInvalid):
    limit: int
    actual: int
    def __init__(self, message: str, limit: int, actual: int) -> None: ...

class Action(_Weakrefable):
    def __init__(self, action_type: str | bytes, buf: _BufferLike) -> None: ...
    @property
    def type(self) -> str: ...
    @property
    def body(self) -> Buffer: ...
    def serialize(self) -> bytes: ...
    @classmethod
    def deserialize(cls, serialized: bytes) -> Action: ...
    __hash__: ClassVar[None]  # type: ignore[assignment]

class ActionType(NamedTuple):
    type: str
    description: str

    def make_action(self, buf: _BufferLike) -> Action: ...

class Result(_Weakrefable):
    def __init__(self, buf: _BufferLike) -> None: ...
    @property
    def body(self) -> Buffer: ...
    def serialize(self) -> bytes: ...
    @classmethod
    def deserialize(cls, serialized: bytes) -> Result: ...
    __hash__: ClassVar[None]  # type: ignore[assignment]

class BasicAuth(_Weakrefable):
    def __init__(
        self, username: str | bytes | None = None, password: str | bytes | None = None
    ) -> None: ...
    @property
    def username(self) -> bytes: ...
    @property
    def password(self) -> bytes: ...
    def serialize(self) -> bytes: ...
    @staticmethod
    def deserialize(serialized: str | bytes) -> BasicAuth: ...
    __hash__: ClassVar[None]  # type: ignore[assignment]

class DescriptorType(enum.Enum):
    UNKNOWN = 0
    PATH = 1
    CMD = 2

class FlightMethod(enum.Enum):
    INVALID = 0
    HANDSHAKE = 1
    LIST_FLIGHTS = 2
    GET_FLIGHT_INFO = 3
    GET_SCHEMA = 4
    DO_GET = 5
    DO_PUT = 6
    DO_ACTION = 7
    LIST_ACTIONS = 8
    DO_EXCHANGE = 9

class FlightDescriptor(_Weakrefable):
    @staticmethod
    def for_path(*path: str | bytes) -> FlightDescriptor: ...
    @staticmethod
    def for_command(command: str | bytes) -> FlightDescriptor: ...
    @property
    def descriptor_type(self) -> DescriptorType: ...
    @property
    def path(self) -> list[bytes] | None: ...
    @property
    def command(self) -> bytes | None: ...
    def serialize(self) -> bytes: ...
    @classmethod
    def deserialize(cls, serialized: bytes) -> FlightDescriptor: ...
    __hash__: ClassVar[None]  # type: ignore[assignment]

class Ticket(_Weakrefable):
    def __init__(self, ticket: str | bytes) -> None: ...
    @property
    def ticket(self) -> bytes: ...
    def serialize(self) -> bytes: ...
    @classmethod
    def deserialize(cls, serialized: bytes) -> Ticket: ...
    __hash__: ClassVar[None]  # type: ignore[assignment]

class Location(_Weakrefable):
    def __init__(self, uri: str | bytes) -> None: ...
    @property
    def uri(self) -> bytes: ...
    def equals(self, other: Location) -> bool: ...
    @staticmethod
    def for_grpc_tcp(host: str | bytes, port: int) -> Location: ...
    @staticmethod
    def for_grpc_tls(host: str | bytes, port: int) -> Location: ...
    @staticmethod
    def for_grpc_unix(path: str | bytes) -> Location: ...
    __hash__: ClassVar[None]  # type: ignore[assignment]

class FlightEndpoint(_Weakrefable):
    def __init__(
        self,
        ticket: Ticket | str | bytes,
        locations: Iterable[str | bytes | Location],
        expiration_time: Scalar | None = None,
        app_metadata: str | bytes = "",
    ) -> None: ...
    @property
    def ticket(self) -> Ticket: ...
    @property
    def locations(self) -> list[Location]: ...
    def serialize(self) -> bytes: ...
    @property
    def expiration_time(self) -> TimestampScalar | None: ...
    @property
    def app_metadata(self) -> bytes: ...
    @classmethod
    def deserialize(cls, serialized: bytes) -> FlightEndpoint: ...
    __hash__: ClassVar[None]  # type: ignore[assignment]

class SchemaResult(_Weakrefable):
    def __init__(self, schema: Schema) -> None: ...
    @property
    def schema(self) -> Schema: ...
    def serialize(self) -> bytes: ...
    @classmethod
    def deserialize(cls, serialized: bytes) -> SchemaResult: ...
    __hash__: ClassVar[None]  # type: ignore[assignment]

class FlightInfo(_Weakrefable):
    def __init__(
        self,
        schema: Schema | None,
        descriptor: FlightDescriptor,
        endpoints: Iterable[FlightEndpoint],
        total_records: int | None = None,
        total_bytes: int | None = None,
        ordered: bool = False,
        app_metadata: str | bytes = "",
    ) -> None: ...
    @property
    def schema(self) -> Schema | None: ...
    @property
    def descriptor(self) -> FlightDescriptor: ...
    @property
    def endpoints(self) -> list[FlightEndpoint]: ...
    @property
    def total_records(self) -> int: ...
    @property
    def total_bytes(self) -> int: ...
    @property
    def ordered(self) -> bool: ...
    @property
    def app_metadata(self) -> bytes: ...
    def serialize(self) -> bytes: ...
    @classmethod
    def deserialize(cls, serialized: bytes) -> FlightInfo: ...
    __hash__: ClassVar[None]  # type: ignore[assignment]

class FlightStreamChunk(_Weakrefable):
    @property
    def data(self) -> RecordBatch | None: ...
    @property
    def app_metadata(self) -> Buffer | None: ...
    def __iter__(self) -> Iterator[RecordBatch | Buffer | None]: ...

class _MetadataRecordBatchReader(_Weakrefable, _ReadPandasMixin):
    # Needs to be separate class so the "real" class can subclass the
    # pure-Python mixin class

    def __iter__(self) -> Self: ...
    def __next__(self) -> FlightStreamChunk: ...
    @property
    def schema(self) -> Schema: ...
    def read_all(self) -> Table: ...
    def read_chunk(self) -> FlightStreamChunk: ...
    def to_reader(self) -> RecordBatchReader: ...
    @property
    def stats(self) -> ReadStats: ...

class MetadataRecordBatchReader(_MetadataRecordBatchReader): ...

class FlightStreamReader(MetadataRecordBatchReader):
    def cancel(self) -> None: ...

class MetadataRecordBatchWriter(_CRecordBatchWriter):
    def begin(self, schema: Schema, options: IpcWriteOptions | None = None) -> None: ...
    def write_metadata(self, buf: _BufferLike) -> None: ...
    # The runtime override does not accept custom_metadata.
    def write_batch(self, batch: RecordBatch) -> None: ...  # type: ignore[override]
    def write_table(self, table: Table, max_chunksize: int | None = None) -> None: ...
    def close(self) -> None: ...
    def write_with_metadata(self, batch: RecordBatch, buf: _BufferLike) -> None: ...

class FlightStreamWriter(MetadataRecordBatchWriter):
    def done_writing(self) -> None: ...

class FlightMetadataReader(_Weakrefable):
    def read(self) -> Buffer | None: ...

class FlightMetadataWriter(_Weakrefable):
    def write(self, message: _BufferLike) -> None: ...

class AsyncioFlightClient:
    def __init__(self, client: FlightClient) -> None: ...
    async def get_flight_info(
        self,
        descriptor: FlightDescriptor,
        *,
        options: FlightCallOptions | None = None,
    ) -> FlightInfo: ...

class FlightClient(_Weakrefable):
    def __init__(
        self,
        location: str | bytes | tuple[str | bytes, int] | Location,
        *,
        tls_root_certs: str | bytes | None = None,
        cert_chain: str | bytes | None = None,
        private_key: str | bytes | None = None,
        override_hostname: str | bytes | None = None,
        middleware: Iterable[ClientMiddlewareFactory] | None = None,
        write_size_limit_bytes: int | None = None,
        disable_server_verification: bool | None = None,
        generic_options: Iterable[tuple[str | bytes, int | str | bytes]] | None = None,
    ) -> None: ...
    @property
    def supports_async(self) -> bool: ...
    def as_async(self) -> AsyncioFlightClient: ...
    def wait_for_available(self, timeout: float = 5) -> None: ...
    def authenticate(
        self, auth_handler: ClientAuthHandler, options: FlightCallOptions | None = None
    ) -> None: ...
    def authenticate_basic_token(
        self,
        username: str | bytes,
        password: str | bytes,
        options: FlightCallOptions | None = None,
    ) -> tuple[bytes, bytes]: ...
    def list_actions(
        self, options: FlightCallOptions | None = None
    ) -> list[ActionType]: ...
    def do_action(
        self,
        action: str | bytes | Action | tuple[str | bytes, _BufferLike],
        options: FlightCallOptions | None = None,
    ) -> Iterator[Result]: ...
    def list_flights(
        self,
        criteria: bytes | None = None,
        options: FlightCallOptions | None = None,
    ) -> Iterator[FlightInfo]: ...
    def get_flight_info(
        self, descriptor: FlightDescriptor, options: FlightCallOptions | None = None
    ) -> FlightInfo: ...
    def get_schema(
        self, descriptor: FlightDescriptor, options: FlightCallOptions | None = None
    ) -> SchemaResult: ...
    def do_get(
        self, ticket: Ticket, options: FlightCallOptions | None = None
    ) -> FlightStreamReader: ...
    def do_put(
        self,
        descriptor: FlightDescriptor,
        schema: Schema,
        options: FlightCallOptions | None = None,
    ) -> tuple[FlightStreamWriter, FlightMetadataReader]: ...
    def do_exchange(
        self, descriptor: FlightDescriptor, options: FlightCallOptions | None = None
    ) -> tuple[FlightStreamWriter, FlightStreamReader]: ...
    def close(self) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(
        self, exc_type: object, exc_value: object, traceback: object
    ) -> None: ...

class FlightDataStream(_Weakrefable): ...

class RecordBatchStream(FlightDataStream):
    def __init__(
        self,
        data_source: RecordBatchReader | Table,
        options: IpcWriteOptions | None = None,
    ) -> None: ...

class GeneratorStream(FlightDataStream):
    def __init__(
        self,
        schema: Schema,
        generator: Iterable[
            FlightDataStream
            | Table
            | RecordBatch
            | RecordBatchReader
            | tuple[RecordBatch, _BufferLike | None]
        ],
        options: IpcWriteOptions | None = None,
    ) -> None: ...

class ServerCallContext(_Weakrefable):
    def peer_identity(self) -> bytes: ...
    def peer(self) -> str: ...
    def is_cancelled(self) -> bool: ...
    def add_header(self, key: str | bytes, value: str | bytes) -> None: ...
    def add_trailer(self, key: str | bytes, value: str | bytes) -> None: ...
    def get_middleware(self, key: str) -> ServerMiddleware | None: ...

class ServerAuthReader(_Weakrefable):
    def read(self) -> bytes: ...

class ServerAuthSender(_Weakrefable):
    def write(self, message: str | bytes) -> None: ...

class ClientAuthReader(_Weakrefable):
    def read(self) -> bytes: ...

class ClientAuthSender(_Weakrefable):
    def write(self, message: str | bytes) -> None: ...

class ServerAuthHandler(_Weakrefable):
    def authenticate(
        self, outgoing: ServerAuthSender, incoming: ServerAuthReader
    ) -> None: ...
    def is_valid(self, token: bytes) -> str | bytes: ...

class ClientAuthHandler(_Weakrefable):
    def authenticate(
        self, outgoing: ClientAuthSender, incoming: ClientAuthReader
    ) -> None: ...
    def get_token(self) -> str | bytes: ...

class CallInfo(NamedTuple):
    method: FlightMethod

class ClientMiddlewareFactory(_Weakrefable):
    def start_call(self, info: CallInfo) -> ClientMiddleware | None: ...

class ClientMiddleware(_Weakrefable):
    def sending_headers(self) -> _Headers | None: ...
    def received_headers(self, headers: dict[str, list[str] | list[bytes]]) -> None: ...
    def call_completed(self, exception: Exception | None) -> None: ...

class ServerMiddlewareFactory(_Weakrefable):
    def start_call(
        self, info: CallInfo, headers: dict[str, list[str] | list[bytes]]
    ) -> ServerMiddleware | None: ...

class TracingServerMiddlewareFactory(ServerMiddlewareFactory): ...

class ServerMiddleware(_Weakrefable):
    def sending_headers(self) -> _Headers | None: ...
    def call_completed(self, exception: Exception | None) -> None: ...

class TracingServerMiddleware(ServerMiddleware):
    trace_context: dict[bytes, bytes]
    def __init__(self, trace_context: dict[bytes, bytes]) -> None: ...

class FlightServerBase(_Weakrefable):
    def __init__(
        self,
        location: str | bytes | tuple[str | bytes, int] | Location | None = None,
        auth_handler: ServerAuthHandler | None = None,
        tls_certificates: list[CertKeyPair]
        | list[tuple[str | bytes, str | bytes]]
        | None = None,
        verify_client: bool | None = None,
        root_certificates: str | bytes | None = None,
        middleware: dict[str, ServerMiddlewareFactory] | None = None,
    ) -> None: ...
    @property
    def port(self) -> int: ...
    def list_flights(
        self, context: ServerCallContext, criteria: bytes
    ) -> Iterable[FlightInfo]: ...
    def get_flight_info(
        self, context: ServerCallContext, descriptor: FlightDescriptor
    ) -> FlightInfo: ...
    def get_schema(
        self, context: ServerCallContext, descriptor: FlightDescriptor
    ) -> SchemaResult: ...
    def do_put(
        self,
        context: ServerCallContext,
        descriptor: FlightDescriptor,
        reader: MetadataRecordBatchReader,
        writer: FlightMetadataWriter,
    ) -> None: ...
    def do_get(
        self, context: ServerCallContext, ticket: Ticket
    ) -> FlightDataStream: ...
    def do_exchange(
        self,
        context: ServerCallContext,
        descriptor: FlightDescriptor,
        reader: MetadataRecordBatchReader,
        writer: MetadataRecordBatchWriter,
    ) -> None: ...
    def list_actions(
        self, context: ServerCallContext
    ) -> Iterable[ActionType | tuple[str | bytes, str | bytes]]: ...
    def do_action(
        self, context: ServerCallContext, action: Action
    ) -> Iterable[Result | _BufferLike] | None: ...
    def serve(self) -> None: ...
    def shutdown(self) -> None: ...
    def wait(self) -> None: ...
    def __enter__(self) -> Self: ...
    def __exit__(
        self, exc_type: object, exc_value: object, traceback: object
    ) -> None: ...

def connect(
    location: str | bytes | tuple[str | bytes, int] | Location,
    *,
    tls_root_certs: str | bytes | None = None,
    cert_chain: str | bytes | None = None,
    private_key: str | bytes | None = None,
    override_hostname: str | bytes | None = None,
    middleware: Iterable[ClientMiddlewareFactory] | None = None,
    write_size_limit_bytes: int | None = None,
    disable_server_verification: bool | None = None,
    generic_options: Iterable[tuple[str | bytes, int | str | bytes]] | None = None,
) -> FlightClient: ...
