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

from collections.abc import Iterable
from typing import IO, Any, Literal

import pandas as pd
from _typeshed import StrPath
from pyarrow import lib
from pyarrow.lib import Table

from ._feather import FeatherError as FeatherError

class FeatherDataset:
    path_or_paths: str | list[str]
    validate_schema: bool

    def __init__(
        self, path_or_paths: str | list[str], validate_schema: bool = True
    ) -> None: ...
    def read_table(self, columns: list[str] | None = None) -> Table: ...
    def validate_schemas(self, piece: Any, table: Table) -> None: ...
    def read_pandas(
        self, columns: list[str] | None = None, use_threads: bool = True
    ) -> pd.DataFrame: ...

def check_chunked_overflow(name: str, col: Any) -> None: ...
def write_feather(
    df: pd.DataFrame | Table | lib.ChunkedArray,
    dest: StrPath | IO[Any] | lib.NativeFile,
    compression: Literal["zstd", "lz4", "uncompressed", "snappy"] | None = None,
    compression_level: int | None = None,
    chunksize: int | None = None,
    version: Literal[1, 2] = 2,
) -> None: ...
def read_feather(
    source: StrPath | IO[Any] | lib.NativeFile,
    columns: list[str] | None = None,
    use_threads: bool = True,
    memory_map: bool = False,
    **kwargs: Any,
) -> pd.DataFrame: ...
def read_table(
    source: StrPath | IO[Any] | lib.NativeFile,
    columns: Iterable[str | int] | None = None,
    memory_map: bool = False,
    use_threads: bool = True,
) -> Table: ...
