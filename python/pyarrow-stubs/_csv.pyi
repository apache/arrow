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

from collections.abc import Callable, Sequence
from typing import IO, Any, Literal, NamedTuple

from _typeshed import StrPath

from pyarrow.lib import (
    DataType,
    MemoryPool,
    NativeFile,
    RecordBatch,
    RecordBatchReader,
    Schema,
    Table,
    _CRecordBatchWriter,
    _Weakrefable,
)

class ReadOptions(_Weakrefable):
    use_threads: bool
    block_size: int | None
    skip_rows: int
    skip_rows_after_names: int
    column_names: Sequence[str] | None
    autogenerate_column_names: bool
    encoding: str

    def __init__(
        self,
        use_threads: bool | None = None,
        *,
        block_size: int | None = None,
        skip_rows: int | None = None,
        skip_rows_after_names: int | None = None,
        column_names: Sequence[str] | None = None,
        autogenerate_column_names: bool | None = None,
        encoding: str = "utf8",
    ) -> None: ...
    def equals(self, other: ReadOptions) -> bool: ...
    def validate(self) -> None: ...

class ParseOptions(_Weakrefable):
    delimiter: str
    quote_char: str | Literal[False]
    double_quote: bool
    escape_char: str | Literal[False]
    newlines_in_values: bool
    ignore_empty_lines: bool
    invalid_row_handler: Callable[[InvalidRow], str] | None

    def __init__(
        self,
        delimiter: str | None = None,
        *,
        quote_char: str | Literal[False] | None = None,
        double_quote: bool | None = None,
        escape_char: str | Literal[False] | None = None,
        newlines_in_values: bool | None = None,
        ignore_empty_lines: bool | None = None,
        invalid_row_handler: Callable[[InvalidRow], str] | None = None,
    ) -> None: ...
    def equals(self, other: ParseOptions) -> bool: ...
    def validate(self) -> None: ...

class ConvertOptions(_Weakrefable):
    check_utf8: bool
    column_types: Schema | dict[str, DataType] | Sequence[tuple[str, DataType]] | None
    null_values: list[str] | None
    true_values: list[str] | None
    false_values: list[str] | None
    decimal_point: str
    strings_can_be_null: bool
    quoted_strings_can_be_null: bool
    include_columns: list[str] | None
    include_missing_columns: bool
    auto_dict_encode: bool
    auto_dict_max_cardinality: int | None
    timestamp_parsers: Sequence[str | _Weakrefable] | None

    def __init__(
        self,
        check_utf8: bool | None = None,
        *,
        column_types: (
            Schema | dict[str, DataType] | Sequence[tuple[str, DataType]] | None
        ) = None,
        null_values: Sequence[str] | None = None,
        true_values: Sequence[str] | None = None,
        false_values: Sequence[str] | None = None,
        decimal_point: str | None = None,
        strings_can_be_null: bool | None = None,
        quoted_strings_can_be_null: bool | None = None,
        include_columns: Sequence[str] | None = None,
        include_missing_columns: bool | None = None,
        auto_dict_encode: bool | None = None,
        auto_dict_max_cardinality: int | None = None,
        timestamp_parsers: Sequence[str | _Weakrefable] | None = None,
    ) -> None: ...
    def equals(self, other: ConvertOptions) -> bool: ...
    def validate(self) -> None: ...

class WriteOptions(_Weakrefable):
    include_header: bool
    batch_size: int
    delimiter: str
    quoting_style: Literal["needed", "all_valid", "none"]
    quoting_header: Literal["needed", "all_valid", "none"]

    def __init__(
        self,
        include_header: bool = True,
        *,
        batch_size: int = 1024,
        delimiter: str = ",",
        quoting_style: Literal["needed", "all_valid", "none"] = "needed",
        quoting_header: Literal["needed", "all_valid", "none"] = "needed",
    ) -> None: ...
    def validate(self) -> None: ...

class InvalidRow(NamedTuple):
    expected_columns: int
    actual_columns: int
    number: int | None
    text: str

class CSVWriter(_CRecordBatchWriter):
    def __init__(
        self,
        sink: StrPath | NativeFile | IO[Any],
        schema: Schema,
        write_options: WriteOptions | None = None,
        *,
        memory_pool: MemoryPool | None = None,
    ) -> None: ...

class CSVStreamingReader(RecordBatchReader): ...

ISO8601: _Weakrefable

def open_csv(
    input_file: StrPath | NativeFile | IO[Any],
    read_options: ReadOptions | None = None,
    parse_options: ParseOptions | None = None,
    convert_options: ConvertOptions | None = None,
    memory_pool: MemoryPool | None = None,
) -> CSVStreamingReader: ...
def read_csv(
    input_file: StrPath | NativeFile | IO[Any],
    read_options: ReadOptions | None = None,
    parse_options: ParseOptions | None = None,
    convert_options: ConvertOptions | None = None,
    memory_pool: MemoryPool | None = None,
) -> Table: ...
def write_csv(
    data: RecordBatch | Table,
    output_file: StrPath | NativeFile | IO[Any],
    write_options: WriteOptions | None = None,
    memory_pool: MemoryPool | None = None,
) -> None: ...
