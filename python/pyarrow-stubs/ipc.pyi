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

import pandas as pd
from pyarrow._stubs_typing import (
    IpcSource,
    KeyValueMetadataInput,
    Sink,
    SupportsPyBuffer,
)
from pyarrow.lib import (
    Buffer,
    KeyValueMetadata,
    MemoryPool,
    Schema,
    _RecordBatchFileReader,
    _RecordBatchFileWriter,
    _RecordBatchStreamReader,
    _RecordBatchStreamWriter,
)
from pyarrow.lib import (
    Alignment as Alignment,
    IpcReadOptions as IpcReadOptions,
    IpcWriteOptions as IpcWriteOptions,
    Message as Message,
    MessageReader as MessageReader,
    MetadataVersion as MetadataVersion,
    ReadStats as ReadStats,
    RecordBatchReader as RecordBatchReader,
    WriteStats as WriteStats,
    _ReadPandasMixin as _ReadPandasMixin,
    get_record_batch_size as get_record_batch_size,
    get_tensor_size as get_tensor_size,
    read_message as read_message,
    read_record_batch as read_record_batch,
    read_schema as read_schema,
    read_tensor as read_tensor,
    write_tensor as write_tensor,
)

class RecordBatchStreamReader(_RecordBatchStreamReader):
    def __init__(
        self,
        source: IpcSource,
        *,
        options: IpcReadOptions | None = None,
        memory_pool: MemoryPool | None = None,
    ) -> None: ...

class RecordBatchStreamWriter(_RecordBatchStreamWriter):
    def __init__(
        self,
        sink: Sink,
        schema: Schema,
        *,
        options: IpcWriteOptions | None = None,
    ) -> None: ...

class RecordBatchFileReader(_RecordBatchFileReader):
    def __init__(
        self,
        source: IpcSource,
        footer_offset: int | None = None,
        *,
        options: IpcReadOptions | None = None,
        memory_pool: MemoryPool | None = None,
    ) -> None: ...

class RecordBatchFileWriter(_RecordBatchFileWriter):
    def __init__(
        self,
        sink: Sink,
        schema: Schema,
        *,
        options: IpcWriteOptions | None = None,
        metadata: KeyValueMetadataInput | KeyValueMetadata | None = None,
    ) -> None: ...

def new_stream(
    sink: Sink,
    schema: Schema,
    *,
    options: IpcWriteOptions | None = None,
) -> RecordBatchStreamWriter: ...
def open_stream(
    source: IpcSource,
    *,
    options: IpcReadOptions | None = None,
    memory_pool: MemoryPool | None = None,
) -> RecordBatchStreamReader: ...
def new_file(
    sink: Sink,
    schema: Schema,
    *,
    options: IpcWriteOptions | None = None,
    metadata: KeyValueMetadataInput | KeyValueMetadata | None = None,
) -> RecordBatchFileWriter: ...
def open_file(
    source: IpcSource,
    footer_offset: int | None = None,
    *,
    options: IpcReadOptions | None = None,
    memory_pool: MemoryPool | None = None,
) -> RecordBatchFileReader: ...
def serialize_pandas(
    df: pd.DataFrame, *, nthreads: int | None = None, preserve_index: bool | None = None
) -> Buffer: ...
def deserialize_pandas(
    buf: Buffer | bytes | SupportsPyBuffer, *, use_threads: bool = True
) -> pd.DataFrame: ...
