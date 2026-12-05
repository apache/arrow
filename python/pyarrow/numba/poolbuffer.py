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

"""Growable Arrow buffers backed by the C++ pool.

``TypedBufferBuilder`` appends values (or bits, for booleans) one at a time
into a ``pa.Buffer`` owned by the Arrow memory pool.  Growth doubles the
capacity.

A buffer builder is a *handle*: its state (pool, size, capacity, data pointer)
lives in the payload of whichever builder owns it, and the owning builder's NRT
destructor frees the pool.

Only the pieces the array builders need are exposed: ``reserve``, ``append``,
``size`` and the code-generation helpers the builder lowering calls.
"""

from __future__ import annotations

import ctypes

from llvmlite import ir
from numba import extending as nbext
from numba import types as nbt
from numba.core import cgutils
from numba.core.base import BaseContext
from numba.core.typing.templates import (
    AttributeTemplate,
    bound_function,
    infer_getattr,
    signature,
)

import pyarrow as pa

from ._utils import (
    ArrowValueType,
    _return_arrow_error_ll,
    get_pyarrow_cpp_func,
    get_pyarrow_dll,
    int64_t,
)


class TypedBufferBuilderType(ArrowValueType):

    def __init__(self, value_type: pa.DataType):
        super().__init__(value_type, f'TypedBufferBuilder({value_type})')


@infer_getattr
class TypedBufferBuilderAttribute(AttributeTemplate):
    key = TypedBufferBuilderType

    @bound_function("TypedBufferBuilder.reserve")
    def resolve_reserve(self, buffer_builder, args, kws):
        if kws or len(args) != 1:
            return
        return signature(nbt.none, nbt.int64)

    @bound_function("TypedBufferBuilder.append")
    def resolve_append(self, buffer_builder, args, kws):
        if kws or len(args) != 1:
            return
        return signature(nbt.none, buffer_builder.numba_type)

    @bound_function("TypedBufferBuilder.append_bytes")
    def resolve_append_bytes(self, buffer_builder, args, kws):
        if kws or len(args) != 2:
            return
        return signature(nbt.none, nbt.voidptr, nbt.int64)


@nbext.register_model(TypedBufferBuilderType)
class TypedBufferBuilderModel(nbext.models.StructModel):
    def __init__(self, dmm, fe_type):
        # a pointer into the owning builder's NRT payload, which keeps it alive
        super().__init__(dmm, fe_type, [('state', nbt.voidptr)])


# {pool, size (items), capacity (items), data}: the buffer builder's state,
# inside the payload of the builder that owns it
BUFFER_STATE = ir.LiteralStructType(
    [cgutils.voidptr_t, int64_t, int64_t, cgutils.voidptr_t])
POOL, SIZE, CAPACITY, DATA = range(4)

FINISHED = "cannot use an Arrow builder after finish()"


class _PoolBufferMeta(ctypes.Structure):
    """The C++ pool buffer's field offsets, in the order numba.cc fills them."""

    _fields_ = [
        ("offset_of_data", ctypes.c_int32),
        ("offset_of_size", ctypes.c_int32),
        ("offset_of_capacity", ctypes.c_int32),
    ]


def _pool_buffer_offsets() -> tuple[int, int, int]:
    """``(data, size, capacity)`` byte offsets, read from the C++ layout."""
    meta = _PoolBufferMeta()
    get_pyarrow_dll().PyArrow_GetPoolBufferMeta(ctypes.byref(meta))
    return (meta.offset_of_data, meta.offset_of_size, meta.offset_of_capacity)


(_pool_buffer_offsetof_data, _pool_buffer_offsetof_size,
 _pool_buffer_offsetof_capacity) = _offsets = _pool_buffer_offsets()
if len(set(_offsets)) != 3 or not all(0 < o < 64 for o in _offsets):
    raise RuntimeError(
        f"unexpected PoolBuffer layout (data, size, capacity): {_offsets}")


def state_ptr(context: BaseContext, builder: ir.IRBuilder,
              buffer_builder_type: TypedBufferBuilderType,
              value: ir.Value) -> ir.Value:
    """The owning builder's ``BUFFER_STATE*`` for this buffer builder.

    Parameters
    ----------
    context : BaseContext
        Numba target context.
    builder : ir.IRBuilder
        LLVM IR builder at the insertion point.
    buffer_builder_type : TypedBufferBuilderType
        Numba type of the buffer builder.
    value : ir.Value
        LLVM value of the buffer builder.
    """
    handle = context.make_helper(builder, buffer_builder_type, value=value)
    return builder.bitcast(handle.state, BUFFER_STATE.as_pointer())


def _refresh_ll(builder: ir.IRBuilder, value_type: pa.DataType,
                state: ir.Value) -> None:
    """Publish the pool's byte capacity and data pointer into *state*."""
    def field_ptr(offset: int, ty: ir.Type) -> ir.Value:
        pool = builder.load(cgutils.gep(builder, state, 0, POOL))
        return builder.inttoptr(
            builder.add(builder.ptrtoint(pool, int64_t), int64_t(offset)),
            ty.as_pointer())

    capacity = builder.load(field_ptr(_pool_buffer_offsetof_capacity, int64_t))
    data = builder.load(field_ptr(_pool_buffer_offsetof_data, cgutils.voidptr_t))
    builder.store(get_item_capacity(builder, value_type, capacity),
                  cgutils.gep(builder, state, 0, CAPACITY))
    builder.store(data, cgutils.gep(builder, state, 0, DATA))


def init_ll(context: BaseContext, builder: ir.IRBuilder,
            value_type: pa.DataType, slot: ir.Value,
            pool: ir.Value) -> ir.Value:
    """A buffer-builder handle whose state is *slot* in the builder's payload.

    Parameters
    ----------
    context : BaseContext
        Numba target context.
    builder : ir.IRBuilder
        LLVM IR builder at the insertion point.
    value_type : pa.DataType
        Arrow type of the buffer's items.
    slot : ir.Value
        Pointer to the state slot in the owning builder's payload.
    pool : ir.Value
        Pool buffer the handle wraps.
    """
    builder.store(pool, cgutils.gep(builder, slot, 0, POOL))
    builder.store(ir.Constant(int64_t, 0), cgutils.gep(builder, slot, 0, SIZE))
    _refresh_ll(builder, value_type, slot)

    handle = cgutils.create_struct_proxy(
        TypedBufferBuilderType(value_type))(context, builder)
    handle.state = builder.bitcast(slot, cgutils.voidptr_t)
    return handle._getvalue()


def _checked_call_ll(context: BaseContext, builder: ir.IRBuilder,
                     func_name: str, args: list[ir.Value]) -> None:
    """Call a ``PyArrow_*`` helper whose negative status is an error."""
    fn = get_pyarrow_cpp_func(builder, func_name)
    status = builder.call(fn, args)
    # the helper returns the Arrow status as a signed int: negative is an error
    # and leaves a Python exception set
    with builder.if_then(builder.icmp_signed('<', status, status.type(0))):
        _return_arrow_error_ll(context, builder)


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
        context, builder, 'PyArrow_PoolBufferReserve',
        [pool, get_byte_capacity(builder, value_type, new_capacity)])
    _refresh_ll(builder, value_type, state)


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
        context, builder, 'PyArrow_PoolBufferResizeExactly',
        [builder.load(cgutils.gep(builder, state, 0, POOL)),
         get_byte_capacity(builder, value_type, size)])
    _refresh_ll(builder, value_type, state)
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


@nbext.overload_attribute(TypedBufferBuilderType, 'size', inline="always")
def typed_buffer_builder_size(buffer_builder):
    def get(buffer_builder):
        return typed_buffer_builder_size_ll(buffer_builder)

    return get


@nbext.intrinsic
def typed_buffer_builder_size_ll(typingctx, buffer_builder_type):
    assert isinstance(buffer_builder_type, TypedBufferBuilderType)
    sig = nbt.int64(buffer_builder_type)

    def codegen(context, builder, signature, args):
        state = state_ptr(context, builder, signature.args[0], args[0])
        return builder.load(cgutils.gep(builder, state, 0, SIZE))

    return sig, codegen


@nbext.lower_builtin('TypedBufferBuilder.reserve',
                     TypedBufferBuilderType, nbt.int64)
def typed_buffer_builder_reserve(context, builder, sig, args):
    state = state_ptr(context, builder, sig.args[0], args[0])
    size = builder.load(cgutils.gep(builder, state, 0, SIZE))
    grow_ll(context, builder, sig.args[0].arrow_type, state,
            builder.add(size, args[1]))
    return context.get_dummy_value()


@nbext.lower_builtin('TypedBufferBuilder.append', TypedBufferBuilderType, nbt.Any)
def typed_buffer_builder_append(context, builder, sig, args):
    state = state_ptr(context, builder, sig.args[0], args[0])
    append_ll(context, builder, sig.args[0].arrow_type, state, args[1])
    return context.get_dummy_value()


@nbext.lower_builtin('TypedBufferBuilder.append_bytes',
                     TypedBufferBuilderType, nbt.voidptr, nbt.int64)
def typed_buffer_builder_append_bytes(context, builder, sig, args):
    """Copy *nbytes* from *source* in one capacity check and one memcpy.

    Parameters
    ----------
    context : BaseContext
        Numba target context.
    builder : ir.IRBuilder
        LLVM IR builder at the insertion point.
    sig : Signature
        Signature of the lowered call.
    args : tuple[ir.Value, ...]
        LLVM values of the call's arguments.
    """
    value_type = sig.args[0].arrow_type
    state = state_ptr(context, builder, sig.args[0], args[0])
    source, nbytes = args[1], args[2]

    index = builder.load(cgutils.gep(builder, state, 0, SIZE))
    needed = builder.add(index, nbytes)
    _make_room_ll(context, builder, value_type, state, needed)

    data = builder.load(cgutils.gep(builder, state, 0, DATA))
    destination = builder.gep(builder.bitcast(data, ir.IntType(8).as_pointer()),
                              [index])
    cgutils.raw_memcpy(builder, destination, source, nbytes, 1)
    builder.store(needed, cgutils.gep(builder, state, 0, SIZE))
    return context.get_dummy_value()
