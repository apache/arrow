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

from collections.abc import Sequence
from typing import Any, Literal

import pandas as pd
from pyarrow._stubs_typing import Sink, Source
from pyarrow.lib import ChunkedArray, NativeFile, Table

from pyarrow._feather import FeatherError as FeatherError

class FeatherDataset:
    paths: list[str] | tuple[str, ...]
    validate_schema: bool

    def __init__(
        self,
        path_or_paths: list[str] | tuple[str, ...],
        validate_schema: bool = True,
    ) -> None: ...
    def read_table(
        self, columns: Sequence[str] | Sequence[int] | None = None
    ) -> Table: ...
    def validate_schemas(self, piece: str, table: Table) -> None: ...
    def read_pandas(
        self,
        columns: Sequence[str] | Sequence[int] | None = None,
        use_threads: bool = True,
    ) -> pd.DataFrame: ...

def check_chunked_overflow(name: str, col: ChunkedArray) -> None: ...
def write_feather(
    df: pd.DataFrame | Table,
    dest: Sink,
    compression: Literal["zstd", "lz4", "uncompressed"] | None = None,
    compression_level: int | None = None,
    chunksize: int | None = None,
    version: Literal[1, 2] = 2,
) -> None: ...
def read_feather(
    source: Source | NativeFile,
    columns: Sequence[str] | Sequence[int] | None = None,
    use_threads: bool = True,
    memory_map: bool = False,
    **kwargs: Any,
) -> pd.DataFrame: ...
def read_table(
    source: Source | NativeFile,
    columns: Sequence[str] | Sequence[int] | None = None,
    memory_map: bool = False,
    use_threads: bool = True,
) -> Table: ...
