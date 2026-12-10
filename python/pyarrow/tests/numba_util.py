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

"""Shared producers and compiled kernels for the numba tests and benchmarks.

Test modules import this only after ``pytest.importorskip("numba")``: importing
it imports numba and ``pyarrow.numba``.
"""

import numpy as np
from numba import njit

from pyarrow.numba import is_valid, register_producer, string_len


@register_producer
class ArrayProducer:
    """A foreign producer: hands out a real array's C array capsule."""

    def __init__(self, array):
        self._array = array

    def __arrow_c_array__(self, requested_schema=None):
        return self._array.__arrow_c_array__(requested_schema)


@register_producer
class StreamProducer:
    """A stream-only producer (the polars/duckdb shape)."""

    def __init__(self, source):
        self._source = source

    def __arrow_c_stream__(self, requested_schema=None):
        return self._source.__arrow_c_stream__(requested_schema)


@njit
def at(a, i):
    return a[i]


@njit
def valid_at(a, i):
    return is_valid(a, i)


@njit
def sum_and_nulls(a):
    total = 0
    nulls = 0
    for i in range(len(a)):
        if a[i] is None:
            nulls += 1
        else:
            total += a[i]
    return total, nulls


@njit
def total(a):
    acc = 0
    for i in range(len(a)):
        if a[i] is not None:
            acc += a[i]
    return acc


@njit
def valid_flags(a):
    out = np.zeros(len(a), np.bool_)
    for i in range(len(a)):
        out[i] = is_valid(a, i)
    return out


@njit
def sizes(a):
    """Byte length per element, -1 for a null (a string column)."""
    out = np.zeros(len(a), np.int64)
    for i in range(len(a)):
        valid = is_valid(a, i)
        if valid:
            out[i] = string_len(a[i])
        else:
            out[i] = -1
    return out


def pandas_series(*args, **kwargs):
    """A pandas Series, or a skip when it lacks the Arrow PyCapsule interface.

    ``pandas.Series`` implements ``__arrow_c_stream__`` only in recent pandas.
    """
    import pytest  # the benchmarks import this module without pytest

    pd = pytest.importorskip("pandas")
    series = pd.Series(*args, **kwargs)
    if not hasattr(series, "__arrow_c_stream__"):
        pytest.skip("this pandas.Series does not implement the Arrow PyCapsule "
                    "interface")
    return series
