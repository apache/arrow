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


"""Arrow PyCapsule producers: their type, and their array for compiled code.

pyarrow imports the capsules (zero copy); the compiled code then reads the
``ArrowArray`` struct pyarrow exports into its argument slot.
"""

from __future__ import annotations

from collections.abc import Hashable

import pyarrow as pa


def no_protocol(obj: object) -> TypeError:
    """``TypeError`` for an object that is not an Arrow producer.

    Parameters
    ----------
    obj : object
        The object that was refused.
    """
    return TypeError(f"{type(obj).__name__} implements neither "
                     "__arrow_c_array__ nor __arrow_c_stream__")


_PROTOCOLS: dict[type, str | None] = {}
_PROTOCOL_NAMES = ("__arrow_c_array__", "__arrow_c_stream__")


def _protocol_of(obj: object) -> str | None:
    """The PyCapsule protocol *obj* exports, decided once per class.
    """
    kind = type(obj)
    if kind not in _PROTOCOLS:
        # class array, class stream, instance array, instance stream: a
        # class-level miss can still be a per-instance wrapper, so ask once
        _PROTOCOLS[kind] = next(
            (name for source in (kind, obj) for name in _PROTOCOL_NAMES
             if getattr(source, name, None) is not None), None)
    return _PROTOCOLS[kind]


def _imported(obj: object) -> pa.Array | pa.ChunkedArray:
    """*obj* as pyarrow data, zero copy: an array, or a stream's chunks.

    A record-batch source (a table, a duckdb or polars frame) is read as its
    first column.
    """
    if isinstance(obj, pa.Table):
        obj = obj.column(0)
    if isinstance(obj, (pa.Array, pa.ChunkedArray)):
        return obj
    protocol = _protocol_of(obj)
    if protocol == "__arrow_c_array__":
        return pa.array(obj)
    if protocol is None:
        raise no_protocol(obj)
    chunked = pa.chunked_array(obj)
    return chunked.flatten()[0] if pa.types.is_struct(chunked.type) else chunked


def array_from(obj: object, concat: bool = True) -> pa.Array:
    """A ``pa.Array`` for *obj*, through the Arrow PyCapsule interface.

    Zero copy, except that a stream of several chunks is concatenated when
    *concat* is true and refused with ``TypeError`` otherwise. Producers that
    only implement ``__arrow_c_stream__`` (polars, duckdb) are read as a
    one-column table.

    Parameters
    ----------
    obj : object
        Arrow PyCapsule producer.
    concat : bool, default True
        Whether to copy a multi-chunk stream into one array.
    """
    if isinstance(obj, pa.Array):
        return obj
    data = _imported(obj)
    if isinstance(data, pa.Array):
        return data
    if data.num_chunks == 1:
        return data.chunk(0)
    if data.num_chunks > 1 and not concat:
        raise TypeError(
            "Arrow stream yields more than one chunk; call from_any() "
            "on it to concatenate them (which copies)")
    return data.combine_chunks()      # no chunks: an empty array of the type


def take_array_into(obj: object, addr: int, dtype: pa.DataType) -> None:
    """Export *obj*'s array into the Numba struct at *addr*.

    Nothing is copied: the struct owns the buffers, and the compiled code's
    cleanup calls its release callback.

    Parameters
    ----------
    obj : object
        ``pa.Array`` or Arrow PyCapsule producer.
    addr : int
        Address of the destination struct.
    dtype : pa.DataType
        Arrow type the compiled code was typed for.
    """
    if not isinstance(obj, pa.Array):   # a pa.Array was typed from its own type
        obj = array_from(obj, concat=False)
        if obj.type != dtype:
            # the compiled code reads the buffers as *dtype*: never hand it others
            raise TypeError(f"producer exported {obj.type}, but the compiled "
                            f"code was typed for {dtype}")
    obj._export_to_c(addr)


_DTYPE_CACHE: dict[tuple[type, Hashable], pa.DataType] = {}
_DTYPE_CACHE_LIMIT = 256


def _dtype_hint(obj: object) -> tuple[type, Hashable] | None:
    """A cheap, hashable stand-in for *obj*'s Arrow type, or ``None``.

    Numba re-types every argument on every call, so importing a stream per call
    would open it (and, for duckdb, run the query) twice per call.

    ``None`` means "cannot be cached": no ``dtype``/``types`` attribute, a
    numpy object column (which says nothing about the Arrow type: two object
    columns can be a string and a struct), or an unhashable hint.
    """
    kind = type(obj)
    if not (hasattr(kind, "dtype") or hasattr(kind, "types")):
        return None
    hint = getattr(obj, "dtype", None)
    if hint is None:
        types_ = getattr(obj, "types", None)
        if types_ is None:
            return None
        hint = tuple(types_)
    if getattr(hint, "kind", "") == "O":
        return None
    return (kind, hint)


def dtype_of(obj: object) -> pa.DataType:
    """*obj*'s pyarrow DataType; a record-batch source gives its first column's.

    Parameters
    ----------
    obj : object
        Arrow PyCapsule producer.
    """
    hint = _dtype_hint(obj)
    if hint is not None:
        try:
            return _DTYPE_CACHE[hint]      # TypeError for an unhashable hint
        except KeyError:
            pass
        except TypeError:
            hint = None
    dtype = _imported(obj).type
    if hint is not None:
        if len(_DTYPE_CACHE) >= _DTYPE_CACHE_LIMIT:
            _DTYPE_CACHE.clear()
        _DTYPE_CACHE[hint] = dtype
    return dtype
