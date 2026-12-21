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

from collections.abc import Iterable, Sequence
from typing import Any, TypedDict

import numpy as np
import pandas as pd

from pandas import DatetimeTZDtype

from pyarrow.lib import Array, ChunkedArray, DataType, Schema, Table

def get_logical_type_map() -> dict[int, str]: ...
def get_logical_type(arrow_type: DataType) -> str: ...
def get_numpy_logical_type_map() -> dict[type[np.generic] | str, str]: ...
def get_logical_type_from_numpy(pandas_collection: pd.Series | pd.Index) -> str: ...
def get_extension_dtype_info(
    column: pd.Series | pd.Index,
) -> tuple[str, dict[str, Any] | None]: ...

class _ColumnMetadata(TypedDict):
    name: str | None
    field_name: str
    pandas_type: str
    numpy_type: str
    metadata: dict[str, Any] | None

def get_column_metadata(
    column: pd.Series | pd.Index,
    name: str | None,
    arrow_type: DataType,
    field_name: str,
) -> _ColumnMetadata: ...
def construct_metadata(
    columns_to_convert: Sequence[pd.Series | pd.Index],
    df: pd.DataFrame,
    column_names: Sequence[str | None],
    index_levels: Sequence[pd.Index],
    index_descriptors: Sequence[str | dict[str, Any]],
    preserve_index: bool | None,
    types: Sequence[DataType],
    column_field_names: Sequence[str] | None = None,
) -> dict[bytes, bytes]: ...
def dataframe_to_types(
    df: pd.DataFrame,
    preserve_index: bool | None,
    columns: Iterable[str | int] | None = None,
) -> tuple[list[str], list[DataType], dict[bytes, bytes]]: ...
def dataframe_to_arrays(
    df: pd.DataFrame,
    schema: Schema | None,
    preserve_index: bool | None,
    nthreads: int | None = 1,
    columns: Iterable[str | int] | None = None,
    safe: bool = True,
) -> tuple[list[Array | ChunkedArray], Schema, int | None]: ...
def get_datetimetz_type(
    values: Any, dtype: Any, type_: DataType | None
) -> tuple[Any, DataType | None]: ...
def make_datetimetz(unit: str, tz: str) -> DatetimeTZDtype: ...
def table_to_dataframe(
    options: Any,
    table: Table,
    categories: Any = None,
    ignore_metadata: bool = False,
    types_mapper: Any = None,
) -> pd.DataFrame: ...
def get_pandas_logical_type_map() -> dict[str, str | type[np.generic]]: ...
def make_tz_aware(series: pd.Series, tz: str) -> pd.Series: ...
