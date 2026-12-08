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

"""Growable Arrow buffers backed by the C++ pool: the code generation.

A buffer's state (pool, size, capacity, data pointer) is a ``BUFFER_STATE``
slot in the payload of the array builder that owns it; that builder's NRT
destructor frees the pool. Values (or bits, for booleans) are appended one at
a time, and growth doubles the capacity.
"""

from __future__ import annotations

from llvmlite import ir
from numba.core import cgutils
from numba.core.base import BaseContext

import pyarrow as pa

from ._utils import _return_arrow_error_ll, get_pyarrow_cpp_func, int64_t


# {pool, size (items), capacity (items), data}: the buffer builder's state,
# inside the payload of the builder that owns it
BUFFER_STATE = ir.LiteralStructType(
    [cgutils.voidptr_t, int64_t, int64_t, cgutils.voidptr_t])
POOL, SIZE, CAPACITY, DATA = range(4)

FINISHED = "cannot use an Arrow builder after finish()"

# {data, capacity (bytes), buffer}: ``PyArrow_PoolBuffer`` from numba.h
POOL_BUFFER = ir.LiteralStructType([cgutils.voidptr_t, int64_t, cgutils.voidptr_t])
POOL_DATA, POOL_CAPACITY = range(2)


def _refresh_ll(builder: ir.IRBuilder, value_type: pa.DataType,
                state: ir.Value) -> None:
    """Publish the pool's byte capacity and data pointer into *state*."""
    pool = builder.bitcast(builder.load(cgutils.gep(builder, state, 0, POOL)),
                           POOL_BUFFER.as_pointer())
    capacity = builder.load(cgutils.gep(builder, pool, 0, POOL_CAPACITY))
    data = builder.load(cgutils.gep(builder, pool, 0, POOL_DATA))
    builder.store(get_item_capacity(builder, value_type, capacity),
                  cgutils.gep(builder, state, 0, CAPACITY))
    builder.store(data, cgutils.gep(builder, state, 0, DATA))


def init_ll(builder: ir.IRBuilder, value_type: pa.DataType, slot: ir.Value,
            pool: ir.Value) -> None:
    """Make the state *slot* an empty buffer backed by *pool*.

    Parameters
    ----------
    builder : ir.IRBuilder
        LLVM IR builder at the insertion point.
    value_type : pa.DataType
        Arrow type of the buffer's items.
    slot : ir.Value
        Pointer to the state slot in the owning builder's payload.
    pool : ir.Value
        Pool buffer the slot owns from here.
    """
    builder.store(pool, cgutils.gep(builder, slot, 0, POOL))
    builder.store(ir.Constant(int64_t, 0), cgutils.gep(builder, slot, 0, SIZE))
    _refresh_ll(builder, value_type, slot)


def _checked_call_ll(context: BaseContext, builder: ir.IRBuilder,
                     value_type: pa.DataType, state: ir.Value,
                     func_name: str, args: list[ir.Value]) -> None:
    """Call a ``PyArrow_*`` helper on *state*'s pool and publish its new state.

    A negative status is an error and leaves a Python exception set; *state*
    is then left as it was.
    """
    fn = get_pyarrow_cpp_func(builder, func_name)
    status = builder.call(fn, args)
    with builder.if_then(builder.icmp_signed('<', status, status.type(0))):
        _return_arrow_error_ll(context, builder)
    _refresh_ll(builder, value_type, state)


def grow_ll(context: BaseContext, builder: ir.IRBuilder,
            value_type: pa.DataType, state: ir.Value,
            new_capacity: ir.Value) -> None:
    """Reserve *new_capacity* items and publish the pool buffer's new state.

    Parameters
    ----------
    context : BaseContext
        Numba target context.
    builder : ir.IRBuilder
        LLVM IR builder at the insertion point.
    value_type : pa.DataType
        Arrow type of the buffer's items.
    state : ir.Value
        Pointer to the buffer state.
    new_capacity : ir.Value
        Capacity to reserve, in items.
    """
    pool = builder.load(cgutils.gep(builder, state, 0, POOL))
    with builder.if_then(cgutils.is_null(builder, pool)):
        context.call_conv.return_user_exc(builder, RuntimeError, (FINISHED,))
    # a negative request would wrap to a huge byte capacity and leave a
    # capacity the pool never had
    with builder.if_then(builder.icmp_signed('<', new_capacity,
                                             new_capacity.type(0))):
        context.call_conv.return_user_exc(
            builder, ValueError, ("cannot reserve a negative capacity",))
    _checked_call_ll(
        context, builder, value_type, state, 'PyArrow_PoolBufferReserve',
        [pool, get_byte_capacity(builder, value_type, new_capacity)])


def _make_room_ll(context: BaseContext, builder: ir.IRBuilder,
                  value_type: pa.DataType, state: ir.Value,
                  needed: ir.Value) -> None:
    """Grow the pool once when *needed* items do not fit; both appends share it."""
    capacity = builder.load(cgutils.gep(builder, state, 0, CAPACITY))
    with builder.if_then(builder.icmp_signed('<', capacity, needed),
                         likely=False):
        grow_ll(context, builder, value_type, state,
                builder.mul(needed, capacity.type(2)))


def append_bit_ll(builder: ir.IRBuilder, data: ir.Value, index: ir.Value,
                  value: ir.Value) -> None:
    """Write bit *index* of the bitmap at *data* to the ``i1`` *value*.

    Clear the target bit, then OR in its value. Constant values fold to
    one AND or OR; variable values need no branch or select.

    Parameters
    ----------
    builder : ir.IRBuilder
        LLVM IR builder at the insertion point.
    data : ir.Value
        Start of the bitmap.
    index : ir.Value
        Bit position.
    value : ir.Value
        Bit to write.
    """
    byte_ptr = builder.gep(data, [builder.udiv(index, index.type(8))])
    shift = builder.trunc(builder.urem(index, index.type(8)), cgutils.int8_t)
    mask = builder.shl(cgutils.int8_t(1), shift)
    bit = builder.shl(builder.zext(value, cgutils.int8_t), shift)
    builder.store(builder.or_(builder.and_(builder.load(byte_ptr),
                                           builder.not_(mask)), bit),
                  byte_ptr)


def append_ll(context: BaseContext, builder: ir.IRBuilder,
              value_type: pa.DataType, state: ir.Value,
              data_value: ir.Value) -> None:
    """Append *data_value* to the pool-backed buffer at *state*.

    Parameters
    ----------
    context : BaseContext
        Numba target context.
    builder : ir.IRBuilder
        LLVM IR builder at the insertion point.
    value_type : pa.DataType
        Arrow type of the buffer's items.
    state : ir.Value
        Pointer to the buffer state.
    data_value : ir.Value
        Value to append.
    """
    index = builder.load(cgutils.gep(builder, state, 0, SIZE))
    index_plus_one = builder.add(index, index.type(1))
    _make_room_ll(context, builder, value_type, state, index_plus_one)

    data = builder.load(cgutils.gep(builder, state, 0, DATA))
    if pa.types.is_boolean(value_type):
        append_bit_ll(builder, data, index, data_value)
    else:
        data = builder.bitcast(data, data_value.type.as_pointer())
        builder.store(data_value, builder.gep(data, [index]))
    builder.store(index_plus_one, cgutils.gep(builder, state, 0, SIZE))


def finish_ll(context: BaseContext, builder: ir.IRBuilder,
              value_type: pa.DataType, state: ir.Value) -> ir.Value:
    """Shrink the pool to the appended size; returns the pool pointer.

    May raise: the caller still owns the builder and everything in it, so a
    failed ``finish()`` leaves a consistent builder behind.

    Parameters
    ----------
    context : BaseContext
        Numba target context.
    builder : ir.IRBuilder
        LLVM IR builder at the insertion point.
    value_type : pa.DataType
        Arrow type of the buffer's items.
    state : ir.Value
        Pointer to the buffer state.
    """
    size = builder.load(cgutils.gep(builder, state, 0, SIZE))
    _checked_call_ll(
        context, builder, value_type, state, 'PyArrow_PoolBufferResizeExactly',
        [builder.load(cgutils.gep(builder, state, 0, POOL)),
         get_byte_capacity(builder, value_type, size)])
    return builder.load(cgutils.gep(builder, state, 0, POOL))


def release_ll(builder: ir.IRBuilder, state: ir.Value) -> None:
    """Give up the pool: the array owns it from here.

    Parameters
    ----------
    builder : ir.IRBuilder
        LLVM IR builder at the insertion point.
    state : ir.Value
        Pointer to the buffer state.
    """
    builder.store(ir.Constant(cgutils.voidptr_t, None),
                  cgutils.gep(builder, state, 0, POOL))
    builder.store(ir.Constant(int64_t, -1), cgutils.gep(builder, state, 0, CAPACITY))


def get_item_capacity(builder: ir.IRBuilder, item_type: pa.DataType,
                      byte_capacity: ir.Value) -> ir.Value:
    if pa.types.is_boolean(item_type):
        return builder.mul(byte_capacity, byte_capacity.type(8))
    return builder.udiv(byte_capacity, byte_capacity.type(item_type.byte_width))


def get_byte_capacity(builder: ir.IRBuilder, item_type: pa.DataType,
                      item_capacity: ir.Value) -> ir.Value:
    if pa.types.is_boolean(item_type):
        return builder.udiv(builder.add(item_capacity, item_capacity.type(7)),
                            item_capacity.type(8))
    return builder.mul(item_capacity, item_capacity.type(item_type.byte_width))


def append_bytes_ll(context: BaseContext, builder: ir.IRBuilder,
                    state: ir.Value, source: ir.Value, nbytes: ir.Value) -> None:
    """Copy *nbytes* from *source* in one capacity check and one memcpy.

    Parameters
    ----------
    context : BaseContext
        Numba target context.
    builder : ir.IRBuilder
        LLVM IR builder at the insertion point.
    state : ir.Value
        Pointer to the state of a ``uint8`` buffer.
    source : ir.Value
        First byte to copy.
    nbytes : ir.Value
        Number of bytes to copy.
    """
    index = builder.load(cgutils.gep(builder, state, 0, SIZE))
    needed = builder.add(index, nbytes)
    _make_room_ll(context, builder, pa.uint8(), state, needed)

    data = builder.load(cgutils.gep(builder, state, 0, DATA))
    destination = builder.gep(builder.bitcast(data, ir.IntType(8).as_pointer()),
                              [index])
    cgutils.raw_memcpy(builder, destination, source, nbytes, 1)
    builder.store(needed, cgutils.gep(builder, state, 0, SIZE))
