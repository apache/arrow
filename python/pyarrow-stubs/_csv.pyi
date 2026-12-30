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

from collections.abc import Callable, Iterable, Mapping
from typing import ClassVar, Literal, NamedTuple

from pyarrow._stubs_typing import Sink, Source
from pyarrow.lib import (
    DataType,
    MemoryPool,
    RecordBatch,
    RecordBatchReader,
    Schema,
    Table,
    _CRecordBatchWriter,
    _Weakrefable,
)

class ReadOptions(_Weakrefable):
    use_threads: bool
    block_size: int
    skip_rows: int
    skip_rows_after_names: int
    @property
    def column_names(self) -> list[str]: ...
    @column_names.setter
    def column_names(self, value: Iterable[str]) -> None: ...
    autogenerate_column_names: bool
    encoding: str

    def __init__(
        self,
        *,
        use_threads: bool | None = None,
        block_size: int | None = None,
        skip_rows: int | None = None,
        skip_rows_after_names: int | None = None,
        column_names: Iterable[str] | None = None,
        autogenerate_column_names: bool | None = None,
        encoding: str = "utf8",
    ) -> None: ...
    def equals(self, other: ReadOptions) -> bool: ...
    __hash__: ClassVar[None]  # type: ignore[assignment]
    def validate(self) -> None: ...

class ParseOptions(_Weakrefable):
    delimiter: str
    quote_char: str | Literal[False]
    double_quote: bool
    escape_char: str | Literal[False]
    newlines_in_values: bool
    ignore_empty_lines: bool
    invalid_row_handler: Callable[[InvalidRow], Literal["skip", "error"]] | None
    pad_short_rows: bool

    def __init__(
        self,
        *,
        delimiter: str | None = None,
        quote_char: str | Literal[False] | None = None,
        double_quote: bool | None = None,
        escape_char: str | Literal[False] | None = None,
        newlines_in_values: bool | None = None,
        ignore_empty_lines: bool | None = None,
        invalid_row_handler: (
            Callable[[InvalidRow], Literal["skip", "error"]] | None
        ) = None,
        pad_short_rows: bool | None = None,
    ) -> None: ...
    def equals(self, other: ParseOptions) -> bool: ...
    __hash__: ClassVar[None]  # type: ignore[assignment]
    def validate(self) -> None: ...

class _ISO8601(_Weakrefable):
    __hash__: ClassVar[None]  # type: ignore[assignment]

class ConvertOptions(_Weakrefable):
    check_utf8: bool
    @property
    def column_types(self) -> dict[str, DataType]: ...
    @column_types.setter
    def column_types(
        self,
        value: Schema
        | Mapping[str, DataType | str]
        | Iterable[tuple[str, DataType | str]],
    ) -> None: ...
    @property
    def default_column_type(self) -> DataType | None: ...
    @default_column_type.setter
    def default_column_type(self, value: DataType | str | None) -> None: ...
    @property
    def null_values(self) -> list[str]: ...
    @null_values.setter
    def null_values(self, value: Iterable[str]) -> None: ...
    @property
    def true_values(self) -> list[str]: ...
    @true_values.setter
    def true_values(self, value: Iterable[str]) -> None: ...
    @property
    def false_values(self) -> list[str]: ...
    @false_values.setter
    def false_values(self, value: Iterable[str]) -> None: ...
    decimal_point: str
    strings_can_be_null: bool
    quoted_strings_can_be_null: bool
    @property
    def include_columns(self) -> list[str]: ...
    @include_columns.setter
    def include_columns(self, value: Iterable[str]) -> None: ...
    include_missing_columns: bool
    auto_dict_encode: bool
    auto_dict_max_cardinality: int
    @property
    def timestamp_parsers(self) -> list[str | _ISO8601]: ...
    @timestamp_parsers.setter
    def timestamp_parsers(self, value: Iterable[str | _ISO8601]) -> None: ...
    @property
    def date_parsers(self) -> list[str | _ISO8601]: ...
    @date_parsers.setter
    def date_parsers(self, value: Iterable[str | _ISO8601]) -> None: ...
    def __init__(
        self,
        *,
        check_utf8: bool | None = None,
        column_types: (
            Schema
            | Mapping[str, DataType | str]
            | Iterable[tuple[str, DataType | str]]
            | None
        ) = None,
        default_column_type: DataType | str | None = None,
        null_values: Iterable[str] | None = None,
        true_values: Iterable[str] | None = None,
        false_values: Iterable[str] | None = None,
        decimal_point: str | None = None,
        strings_can_be_null: bool | None = None,
        quoted_strings_can_be_null: bool | None = None,
        include_columns: Iterable[str] | None = None,
        include_missing_columns: bool | None = None,
        auto_dict_encode: bool | None = None,
        auto_dict_max_cardinality: int | None = None,
        timestamp_parsers: Iterable[str | _ISO8601] | None = None,
        date_parsers: Iterable[str | _ISO8601] | None = None,
    ) -> None: ...
    def equals(self, other: ConvertOptions) -> bool: ...
    __hash__: ClassVar[None]  # type: ignore[assignment]
    def validate(self) -> None: ...

class WriteOptions(_Weakrefable):
    include_header: bool
    batch_size: int
    delimiter: str
    eol: str
    null_string: str
    quoting_style: Literal["needed", "all_valid", "none"]
    quoting_header: Literal["needed", "all_valid", "none"]

    def __init__(
        self,
        *,
        include_header: bool | None = None,
        batch_size: int | None = None,
        delimiter: str | None = None,
        eol: str | None = None,
        null_string: str | None = None,
        quoting_style: Literal["needed", "all_valid", "none"] | None = None,
        quoting_header: Literal["needed", "all_valid", "none"] | None = None,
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
        sink: Sink,
        schema: Schema,
        *,
        write_options: WriteOptions | None = None,
        memory_pool: MemoryPool | None = None,
    ) -> None: ...

class CSVStreamingReader(RecordBatchReader): ...

ISO8601: _ISO8601

def open_csv(
    input_file: Source,
    read_options: ReadOptions | None = None,
    parse_options: ParseOptions | None = None,
    convert_options: ConvertOptions | None = None,
    memory_pool: MemoryPool | None = None,
) -> CSVStreamingReader: ...
def read_csv(
    input_file: Source,
    read_options: ReadOptions | None = None,
    parse_options: ParseOptions | None = None,
    convert_options: ConvertOptions | None = None,
    memory_pool: MemoryPool | None = None,
) -> Table: ...
def write_csv(
    data: RecordBatch | Table,
    output_file: Sink,
    write_options: WriteOptions | None = None,
    memory_pool: MemoryPool | None = None,
) -> None: ...
