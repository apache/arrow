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

# Stub for the pyarrow.lib C extension module.

from typing import Any, Self, final

from pyarrow.__lib.array import *  # noqa: F401,F403
from pyarrow.__lib.builder import *  # noqa: F401,F403
from pyarrow.__lib.compat import *  # noqa: F401,F403
from pyarrow.__lib.config import *  # noqa: F401,F403
from pyarrow.__lib.device import *  # noqa: F401,F403
from pyarrow.__lib.error import *  # noqa: F401,F403
from pyarrow.__lib.io import *  # noqa: F401,F403
from pyarrow.__lib.ipc import *  # noqa: F401,F403
from pyarrow.__lib.memory import *  # noqa: F401,F403
from pyarrow.__lib.scalar import *  # noqa: F401,F403
from pyarrow.__lib.table import *  # noqa: F401,F403
from pyarrow.__lib.tensor import *  # noqa: F401,F403
from pyarrow.__lib.types import *  # noqa: F401,F403

@final
class Month(tuple[int]):
    months: int

    def __new__(cls, sequence: tuple[int] | list[int]) -> Self: ...

@final
class DayTime(tuple[int, int]):
    days: int
    milliseconds: int

    def __new__(cls, sequence: tuple[int, int] | list[int]) -> Self: ...

@final
class MonthDayNano(tuple[int, int, int]):
    months: int
    days: int
    nanoseconds: int

    def __new__(cls, sequence: tuple[int, int, int] | list[int]) -> Self: ...

def cpu_count() -> int: ...
def set_cpu_count(count: int) -> None: ...
def is_opentelemetry_enabled() -> bool: ...
def is_threading_enabled() -> bool: ...

Type_NA: int
Type_BOOL: int
Type_UINT8: int
Type_INT8: int
Type_UINT16: int
Type_INT16: int
Type_UINT32: int
Type_INT32: int
Type_UINT64: int
Type_INT64: int
Type_HALF_FLOAT: int
Type_FLOAT: int
Type_DOUBLE: int
Type_DECIMAL32: int
Type_DECIMAL64: int
Type_DECIMAL128: int
Type_DECIMAL256: int
Type_DATE32: int
Type_DATE64: int
Type_TIMESTAMP: int
Type_TIME32: int
Type_TIME64: int
Type_DURATION: int
Type_INTERVAL_MONTHS: int
Type_INTERVAL_DAY_TIME: int
Type_INTERVAL_MONTH_DAY_NANO: int
Type_BINARY: int
Type_STRING: int
Type_LARGE_BINARY: int
Type_LARGE_STRING: int
Type_FIXED_SIZE_BINARY: int
Type_BINARY_VIEW: int
Type_STRING_VIEW: int
Type_LIST: int
Type_LARGE_LIST: int
Type_LIST_VIEW: int
Type_LARGE_LIST_VIEW: int
Type_MAP: int
Type_FIXED_SIZE_LIST: int
Type_STRUCT: int
Type_SPARSE_UNION: int
Type_DENSE_UNION: int
Type_DICTIONARY: int
Type_RUN_END_ENCODED: int

UnionMode_SPARSE: int
UnionMode_DENSE: int

def __getattr__(name: str) -> Any: ...
