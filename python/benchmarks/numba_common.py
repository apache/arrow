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

"""Shared sizes and data for the Numba benchmarks."""

from decimal import Decimal

import numpy as np

import pyarrow as pa

N = 1 << 20

# The optional features this revision implements; ``require`` skips the
# benchmarks of the others.
FEATURES = frozenset()


class Unavailable(NotImplementedError):
    """A benchmark skipped on purpose (asv skips a setup raising it)."""


def require(feature):
    if feature is not None and feature not in FEATURES:
        raise Unavailable(f"{feature} is not in this revision")


def numba_module():
    """``numba``, after importing ``pyarrow.numba`` to register its types."""
    try:
        import numba
    except ImportError:
        raise Unavailable("numba is not installed")
    import pyarrow.numba  # noqa: F401  (registers the array and builder types)
    return numba


def nullable_ints(n=N):
    """Every third element null."""
    data = np.arange(n, dtype=np.int64)
    return pa.array(np.where(np.arange(n) % 3, data, 0),
                    mask=np.arange(n) % 3 == 0)


def dense_ints(n=N):
    """No null bitmap at all."""
    return pa.array(np.arange(n, dtype=np.int64))


def dense_values(n=N):
    """A raw ``int64`` array: what a bulk append consumes."""
    return np.arange(n, dtype=np.int64)


def null_mask(n=N):
    """One ``bool_`` per element: False marks a null, every third one."""
    return (np.arange(n) % 3) != 0


def strings(n=N):
    return pa.array([b"abcdefgh" if i % 3 else None for i in range(n)],
                    type=pa.string())


def chunked_strings(n=N):
    source = strings(n)
    return pa.chunked_array([source[: n // 2], source[n // 2:]])


def chunked_ints(n=N):
    data = np.arange(n, dtype=np.int64)
    return pa.chunked_array([pa.array(data[: n // 2]), pa.array(data[n // 2:])],
                            type=pa.int64())


def batch(n=N):
    return pa.record_batch({"x": pa.array(np.arange(n, dtype=np.int64))})


def values(arrow_type, n=N):
    """One million values of *arrow_type*, null every third."""
    if arrow_type == "bool":
        return [(i % 2 == 0) if i % 3 else None for i in range(n)]
    if arrow_type == "decimal128":
        return [Decimal(i % 10000) / 100 if i % 3 else None for i in range(n)]
    if arrow_type == "fixed_size_binary":
        return [b"abcdefgh" if i % 3 else None for i in range(n)]
    if arrow_type in ("string", "large_string", "binary", "large_binary"):
        return [b"abcdefgh"[: (i % 8) + 1] if i % 3 else None
                for i in range(n)]
    return [i % 100 if i % 3 else None for i in range(n)]
