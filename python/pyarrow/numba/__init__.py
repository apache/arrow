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

"""Run Numba compiled code on Arrow arrays, and build Arrow arrays in it.

Reading is zero-copy: the producer's buffers are passed to the compiled code,
never copied. Building appends into pool-backed buffers and hands them to
Arrow on ``finish()``. The null test is emitted only for arrays that have
nulls.

>>> import numba as nb
>>> import pyarrow as pa
>>> @nb.njit
... def sum_and_nulls(a):
...     total = 0
...     nulls = 0
...     for i in range(len(a)):
...         if a[i] is None:
...             nulls += 1
...         else:
...             total += a[i]
...     return total, nulls
>>> sum_and_nulls(pa.array([2, 3, None] * 50))
(250, 50)

Element types
-------------
=====================  =================================================
Arrow type             ``a[i]`` in ``@njit``
=====================  =================================================
int8 .. int64          ``Optional[int]``
uint8 .. uint64        ``Optional[int]``
float32, float64       ``Optional[float]``
date32/64, time32/64   storage integer (days, ms, s, us)
timestamp, duration    storage integer
string, binary,        ``StringView``: ``string_len(v)``, ``v.valid``,
fixed_size_binary      boxes to bytes
decimal128             ``(high, low)``, exact; see ``decimal_to_float``
bool                   ``Optional[bool]``, read from the bit-packed buffer
=====================  =================================================

Any other type (nested, dictionary, decimal256) raises ``TypeError`` when it
is first seen, rather than reading the wrong buffer.

Producers
---------
pyarrow arrays are accepted as they are. Anything else implementing
``__arrow_c_array__`` or ``__arrow_c_stream__`` is accepted once its class is
registered, or per call through ``from_any()`` which needs no registration::

    >>> from pyarrow.numba import register_producer
    >>> register_producer(polars.Series)      # doctest: +SKIP

Limits
------
* A ``StringView`` carries its own validity as ``v.valid``: a null element
  still yields a view, so nothing silently reads a null's offsets.
* A stream yielding more than one chunk raises; ``from_any()`` concatenates,
  which copies.
* ``decimal128`` has no 128-bit arithmetic in ``@njit``: the two words are
  exact, ``decimal_to_float()`` is a double. ``+`` on two ``(high, low)``
  pairs concatenates the tuples, it does not add the values.
* Returning an array *argument* raises
  ``NotImplementedError`` at compile time: its buffers are released when the
  call returns. Return a built array instead.
* An array argument, and every ``StringView`` read from
  one, borrows the caller's buffers for the duration of the
  call only. Keeping one past the call, in a ``numba.typed.List``, a typed
  ``Dict`` or a jitclass, leaves it pointing at released memory: a later read
  returns garbage or crashes. Keep the values themselves, or build an array.

Building
--------
One builder per supported type: the eleven scalar builders plus
``StringBuilder``/``LargeStringBuilder``/``BinaryBuilder``/``LargeBinaryBuilder``.
A var-width builder keeps ``[validity, offsets, data]`` and copies each value
with one memcpy.

Builders and built arrays are reference-counted by Numba's runtime: an
unfinished builder, or a built array that is not returned, is freed with its
last reference, and a builder may be passed to or returned from other compiled
functions. ``finish()`` hands the buffers to the array and leaves the builder
spent: any later ``append``, ``reserve`` or ``finish`` raises ``RuntimeError``.
A built array can be returned to Python once.

>>> from pyarrow.numba import Float64Builder
>>> @nb.njit
... def build():
...     b = Float64Builder()
...     b.reserve(3)
...     b.append(1.5)
...     b.append(None)
...     return b.finish()
>>> build().to_pylist()
[1.5, None]
"""

from __future__ import annotations

from ._capsule import array_from as from_any
from .array import register_producer
from .array_access import decimal_to_float, is_valid, string_len
from .builder import (
    BinaryBuilder,
    BoolBuilder,
    Float32Builder,
    Float64Builder,
    Int8Builder,
    Int16Builder,
    Int32Builder,
    Int64Builder,
    LargeBinaryBuilder,
    LargeStringBuilder,
    StringBuilder,
    UInt8Builder,
    UInt16Builder,
    UInt32Builder,
    UInt64Builder,
)

__all__ = [
    "BinaryBuilder",
    "BoolBuilder",
    "Float32Builder",
    "Float64Builder",
    "Int8Builder",
    "Int16Builder",
    "Int32Builder",
    "Int64Builder",
    "LargeBinaryBuilder",
    "LargeStringBuilder",
    "StringBuilder",
    "UInt8Builder",
    "UInt16Builder",
    "UInt32Builder",
    "UInt64Builder",
    "decimal_to_float",
    "from_any",
    "is_valid",
    "register_producer",
    "string_len",
]


def _register() -> bool:
    """Entry point: importing this module is what registers the extension."""
    return True
