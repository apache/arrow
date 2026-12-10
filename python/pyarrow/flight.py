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

def _load_pyarrow_flight():
    # Flight support can be installed separately, as the pyarrow-flight
    # package. Importing it loads libarrow_flight so that pyarrow._flight can
    # be imported.
    from importlib.metadata import PackageNotFoundError, version
    from pyarrow import __version__
    try:
        installed = version("pyarrow-flight")
    except PackageNotFoundError:
        return
    # libarrow_flight only works with the libarrow of the exact same build.
    # A patch release keeps the library file names, so check the version
    # before importing: pyarrow._flight would load a mismatched library.
    if installed != __version__:
        raise ImportError(
            f"pyarrow-flight {installed} is installed, but pyarrow is "
            f"{__version__}. Install the matching version with "
            f"'pip install \"pyarrow-flight=={__version__}\"'"
        )
    try:
        import pyarrow_flight  # noqa: F401
    except (ImportError, OSError) as exc:
        raise ImportError(
            f"pyarrow-flight could not be loaded: {exc}") from None


_load_pyarrow_flight()

try:
    from pyarrow._flight import (  # noqa:F401
        connect,
        Action,
        ActionType,
        BasicAuth,
        CallInfo,
        CertKeyPair,
        ClientAuthHandler,
        ClientMiddleware,
        ClientMiddlewareFactory,
        DescriptorType,
        FlightCallOptions,
        FlightCancelledError,
        FlightClient,
        FlightDataStream,
        FlightDescriptor,
        FlightEndpoint,
        FlightError,
        FlightInfo,
        FlightInternalError,
        FlightMetadataReader,
        FlightMetadataWriter,
        FlightMethod,
        FlightServerBase,
        FlightServerError,
        FlightStreamChunk,
        FlightStreamReader,
        FlightStreamWriter,
        FlightTimedOutError,
        FlightUnauthenticatedError,
        FlightUnauthorizedError,
        FlightUnavailableError,
        FlightWriteSizeExceededError,
        GeneratorStream,
        Location,
        MetadataRecordBatchReader,
        MetadataRecordBatchWriter,
        RecordBatchStream,
        Result,
        SchemaResult,
        ServerAuthHandler,
        ServerCallContext,
        ServerMiddleware,
        ServerMiddlewareFactory,
        Ticket,
        TracingServerMiddlewareFactory,
    )
except ImportError as exc:
    msg = f"The pyarrow installation is not built with support for 'flight' ({exc})"
    if not isinstance(exc, ModuleNotFoundError):
        # pyarrow._flight exists, but libarrow_flight could not be loaded.
        msg += (
            ". If pyarrow was installed from PyPI, Flight support is provided "
            "by the separate 'pyarrow-flight' package: install it with "
            "'pip install \"pyarrow[flight]\"'"
        )
    raise ImportError(msg) from None
