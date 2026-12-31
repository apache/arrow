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
    raise ImportError(
        f"The pyarrow installation is not built with support for 'flight' ({str(exc)})"
    ) from None


def _flight_missing():
    """
    Whether this pyarrow expects pyarrow-flight but it isn't installed.

    Only PyPI wheels are built with use_side_wheels; conda, distro
    packages and source builds provide Flight themselves.
    """
    from pyarrow.lib import build_info
    if not build_info.use_side_wheels:
        return False
    try:
        import pyarrow_flight  # noqa: F401
    except ImportError:
        return True
    return False


def _warn_flight_missing():
    if not _flight_missing():
        return
    import warnings
    warnings.warn(
        "Starting with pyarrow 29.0.0, Flight support is provided by the "
        "separate 'pyarrow-flight' package. Install it with "
        "'pip install \"pyarrow[flight]\"'.",
        FutureWarning, stacklevel=3)


# Importing pyarrow.flight is the use point: warn here, once per process
# (the module body only runs once).
_warn_flight_missing()
