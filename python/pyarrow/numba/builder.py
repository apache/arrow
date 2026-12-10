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

"""Array builders: per-element code generation.

The type and typing rules are in ``builder_types``. Here: construction, the
NRT destructor, ``append``, ``reserve`` and ``finish``. Each buffer is a slot
of the builder's payload, written through the ``poolbuffer`` helpers.
"""

from __future__ import annotations

from collections.abc import Callable

from llvmlite import ir
from numba import extending as nbext
from numba import types as nbt
from numba.core import cgutils
from numba.core.base import BaseContext
from numba.core.typing.context import BaseContext as TypingContext
from numba.core.typing.templates import Signature, signature

from ._utils import (
    MEMINFO,
    _arrow_type_to_nb_type,
    _is_var_width,
    _return_arrow_error_ll,
    get_pyarrow_cpp_func,
    int64_t,
    nrt_alloc_ll,
    nrt_dtor,
)
from .array import _ARRAY_FIELDS, _array_dtor, _array_type
from .array_access import StringViewType, string_view_data
from .builder_types import (  # noqa: F401  (the package's public builder face)
    BUILDER_STATE,
    OFFSETS,
    VALIDITY,
    VALUES,
    ArrayBuilder,
    ArrayBuilderAttribute,
    ArrayBuilderModel,
    ArrayBuilderType,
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
    _builder_typer,
    _data_buffer_type,
    _offsets_type,
)
from .poolbuffer import (
    FINISHED,
    POOL,
    SIZE,
    append_bytes_ll,
    append_ll,
    finish_ll,
    grow_ll,
    init_ll,
    release_ll,
)


def _state_ll(context: BaseContext, builder: ir.IRBuilder,
              typ: ArrayBuilderType, value: ir.Value) -> ir.Value:
    """The ``BUILDER_STATE*`` payload of the array builder *value*."""
    array_builder = context.make_helper(builder, typ, value=value)
    return builder.bitcast(array_builder.state, BUILDER_STATE.as_pointer())


def _slot_ll(builder: ir.IRBuilder, state: ir.Value, k: int) -> ir.Value:
    """The ``BUFFER_STATE*`` of buffer slot *k* in *state*."""
    return cgutils.gep(builder, state, 0, 1, k)


def _builder_dtor(module: ir.Module) -> ir.Function:
    """Free every pool the builder still owns."""
    def emit(builder: ir.IRBuilder, payload: ir.Value) -> None:
        state = builder.bitcast(payload, BUILDER_STATE.as_pointer())
        for k in range(3):
            pool = builder.load(cgutils.gep(builder, _slot_ll(builder, state, k),
                                            0, POOL))
            with builder.if_then(cgutils.is_not_null(builder, pool)):
                builder.call(get_pyarrow_cpp_func(
                    builder, 'PyArrow_PoolBufferDestroy'), [pool])

    return nrt_dtor(module, '_pyarrow_numba_builder_dtor', emit)


# a plain lowering, not an @intrinsic: the model embeds pointers, which the
# intrinsic path cannot handle
def builder_ctor(context: BaseContext, builder: ir.IRBuilder,
                 sig: Signature, args: tuple[ir.Value, ...]) -> ir.Value:
    typ = sig.return_type
    meminfo, state = nrt_alloc_ll(context, builder, BUILDER_STATE,
                                  _builder_dtor(builder.module))
    for k, arrow_type in typ.buffers.items():
        # room for the leading zero offset, so seeding it cannot fail
        initial = arrow_type.byte_width if k == OFFSETS else 0
        fn = get_pyarrow_cpp_func(builder, 'PyArrow_AllocatePoolBuffer')
        pool = builder.call(fn, [int64_t(initial)])
        with builder.if_then(cgutils.is_null(builder, pool)):
            # destroys the pools made so far
            context.nrt.decref(builder, MEMINFO, meminfo)
            _return_arrow_error_ll(context, builder)
        init_ll(builder, arrow_type, _slot_ll(builder, state, k), pool)

    if OFFSETS in typ.buffers:
        # the leading offset, seeded once: every later entry follows the size
        offsets = typ.buffers[OFFSETS]
        zero = ir.Constant(context.get_value_type(_arrow_type_to_nb_type(offsets)), 0)
        append_ll(context, builder, offsets, _slot_ll(builder, state, OFFSETS), zero)

    out = cgutils.create_struct_proxy(typ)(context, builder)
    out.meminfo = meminfo
    out.state = builder.bitcast(state, cgutils.voidptr_t)
    return out._getvalue()


for _builder_cls in ArrayBuilder.__subclasses__():
    nbext.type_callable(_builder_cls)(_builder_typer(_builder_cls.arrow_type))
    nbext.lower_builtin(_builder_cls)(builder_ctor)


def _appender(k: int) -> Callable[..., object]:
    """An intrinsic appending one item, cast to the slot's type, to slot *k*."""
    @nbext.intrinsic
    def append(typingctx: TypingContext, array_builder: nbt.Type,
               value: nbt.Type) -> tuple[Signature, Callable[..., None]] | None:
        if (not isinstance(array_builder, ArrayBuilderType)
                or k not in array_builder.buffers):
            return None
        arrow_type = array_builder.buffers[k]

        def codegen(context, builder, sig, args):
            state = _state_ll(context, builder, sig.args[0], args[0])
            append_ll(context, builder, arrow_type, _slot_ll(builder, state, k),
                      args[1])
            return context.get_dummy_value()

        return nbt.none(array_builder, _arrow_type_to_nb_type(arrow_type)), codegen

    return append


_append_validity = _appender(VALIDITY)
_append_offset = _appender(OFFSETS)
_append_value = _appender(VALUES)


@nbext.intrinsic
def _values_size(typingctx: TypingContext, array_builder: nbt.Type) -> object:
    """Items appended to the values buffer: bytes, for a var-width builder."""
    def codegen(context, builder, sig, args):
        state = _state_ll(context, builder, sig.args[0], args[0])
        return builder.load(cgutils.gep(builder, _slot_ll(builder, state, VALUES),
                                        0, SIZE))

    return nbt.int64(array_builder), codegen


@nbext.intrinsic
def _append_value_bytes(typingctx: TypingContext, array_builder: nbt.Type,
                        source: nbt.Type, nbytes: nbt.Type) -> object:
    """Copy *nbytes* from *source* into a var-width builder's values buffer."""
    def codegen(context, builder, sig, args):
        state = _state_ll(context, builder, sig.args[0], args[0])
        append_bytes_ll(context, builder, _slot_ll(builder, state, VALUES),
                        args[1], args[2])
        return context.get_dummy_value()

    return nbt.none(array_builder, nbt.voidptr, nbt.int64), codegen


@nbext.intrinsic
def _reserve(typingctx: TypingContext, array_builder: nbt.Type,
             capacity: nbt.Type) -> object:
    """Room for *capacity* more items in every buffer."""
    def codegen(context, builder, sig, args):
        typ = sig.args[0]
        state = _state_ll(context, builder, typ, args[0])
        for k, arrow_type in typ.buffers.items():
            slot = _slot_ll(builder, state, k)
            size = builder.load(cgutils.gep(builder, slot, 0, SIZE))
            grow_ll(context, builder, arrow_type, slot, builder.add(size, args[1]))
        return context.get_dummy_value()

    return nbt.none(array_builder, nbt.int64), codegen


@nbext.intrinsic
def builder_increment_null_count(typingctx: TypingContext,
                                 array_builder: nbt.Type, is_null: nbt.Type
                                 ) -> tuple[Signature, Callable[..., None]]:
    """Add *is_null* (a boolean, 0 or 1) to the null count, without a branch.

    Parameters
    ----------
    typingctx : TypingContext
        Numba typing context.
    array_builder : nbt.Type
        Numba type of the builder.
    is_null : nbt.Type
        Numba type of the null flag.
    """
    assert isinstance(array_builder, ArrayBuilderType)
    sig = nbt.none(array_builder, nbt.boolean)

    def codegen(context, builder, sig, args):
        state = _state_ll(context, builder, sig.args[0], args[0])
        null_count_ptr = cgutils.gep(builder, state, 0, 0)
        null_count = builder.load(null_count_ptr)
        builder.store(builder.add(null_count,
                                  builder.zext(args[1], null_count.type)),
                      null_count_ptr)
        return context.get_dummy_value()

    return sig, codegen


@nbext.intrinsic
def bytes_data(typingctx: TypingContext, value_type: nbt.Type) -> object:
    """The first byte of a ``bytes`` value, for the bulk builder copy.

    Parameters
    ----------
    typingctx : TypingContext
        Numba typing context.
    value_type : nbt.Type
        Numba type of the value.
    """

    def codegen(context, builder, signature, args):
        value = context.make_helper(builder, value_type, value=args[0])
        return builder.bitcast(value.data, ir.IntType(8).as_pointer())

    return signature(nbt.voidptr, value_type), codegen


@nbext.overload_method(ArrayBuilderType, 'append', inline="always")
def builder_append(builder, value):
    """
    Append a value to the array builder.

    Parameters
    ----------
    builder : ArrayBuilderType
        The array builder instance.
    value : nbt.Type
        The value to append.
    """
    if _is_var_width(builder.arrow_type):
        if value == nbt.none:
            def append_null(builder, value):
                _append_validity(builder, False)
                _append_offset(builder, _values_size(builder))
                builder_increment_null_count(builder, True)
            return append_null

        if isinstance(value, nbt.Bytes):
            def append_bytes(builder, value):
                _append_value_bytes(builder, bytes_data(value), len(value))
                _append_validity(builder, True)
                _append_offset(builder, _values_size(builder))
            return append_bytes

        if isinstance(value, StringViewType):
            def append_view(builder, value):
                if value.valid:
                    _append_value_bytes(builder, string_view_data(value),
                                        value.end - value.start)
                else:
                    builder_increment_null_count(builder, True)
                _append_validity(builder, value.valid)
                _append_offset(builder, _values_size(builder))
            return append_view

        return

    if value == nbt.none:
        # the data buffer still needs a placeholder of its own type
        element = builder.numba_type
        zero = (0.0 if isinstance(element, nbt.Float)
                else False if element == nbt.boolean else 0)

        def append_impl(builder, value):
            _append_validity(builder, False)
            _append_value(builder, zero)
            builder_increment_null_count(builder, True)
        return append_impl
    else:
        def append_impl(builder, value):
            _append_validity(builder, True)
            _append_value(builder, value)
        return append_impl


@nbext.overload_method(ArrayBuilderType, 'reserve', inline="always")
def builder_reserve(builder, capacity):
    """
    Reserve additional capacity for the array builder.

    Parameters
    ----------
    builder : ArrayBuilderType
        The array builder instance.
    capacity : nbt.Type
        Numba type of the number of elements to reserve space for.
    """
    def impl(builder, capacity):
        _reserve(builder, capacity)
    return impl


@nbext.lower_builtin('ArrayBuilder.finish', ArrayBuilderType)
def builder_finish(context: BaseContext, builder: ir.IRBuilder,
                   sig: Signature, args: tuple[ir.Value, ...]) -> ir.Value:
    """
    Finish building the array and export it as an Arrow array.

    Parameters
    ----------
    context : BaseContext
        The Numba compilation context.
    builder : ir.IRBuilder
        The IR builder instance.
    sig : Signature
        The function signature.
    args : tuple[ir.Value, ...]
        The function arguments.

    Returns
    -------
    ir.Value
        The exported Arrow array.
    """
    typ = sig.args[0]
    state = _state_ll(context, builder, typ, args[0])
    slots = {k: _slot_ll(builder, state, k) for k in typ.buffers}

    pool = builder.load(cgutils.gep(builder, slots[VALIDITY], 0, POOL))
    with builder.if_then(cgutils.is_null(builder, pool)):
        context.call_conv.return_user_exc(builder, RuntimeError, (FINISHED,))

    length = builder.load(cgutils.gep(builder, slots[VALIDITY], 0, SIZE))
    null_count = builder.load(cgutils.gep(builder, state, 0, 0))
    # exactly the buffers the type has, in Arrow order
    pools = [finish_ll(context, builder, arrow_type, slots[k])
             for k, arrow_type in typ.buffers.items()]

    # the array owns a struct of its own, in its own NRT payload
    array_type = _array_type(typ.arrow_type)
    meminfo, c_array = nrt_alloc_ll(
        context, builder, context.get_data_type(array_type),
        _array_dtor(builder.module))
    # the export owns the pools from here, even if it fails
    for slot in slots.values():
        release_ll(builder, slot)

    buffer_ptrs = cgutils.pack_array(builder, pools)
    # LLVM doesn't implicitly cast `[n x x*]*` to `void**`
    buffer_ptrs = builder.bitcast(
        cgutils.alloca_once_value(builder, buffer_ptrs),
        cgutils.voidptr_t.as_pointer())
    fn = get_pyarrow_cpp_func(builder, 'PyArrow_MakeAndExportArray')
    status = builder.call(
        fn, [cgutils.int32_t(typ.arrow_type.id), length, null_count,
             cgutils.int32_t(len(pools)), buffer_ptrs,
             builder.bitcast(c_array, cgutils.voidptr_t)])
    with builder.if_then(builder.icmp_signed('<', status, status.type(0))):
        # the C++ already set the Python exception: do not overwrite it
        context.nrt.decref(builder, MEMINFO, meminfo)
        _return_arrow_error_ll(context, builder)

    exported = cgutils.create_struct_proxy(array_type)(
        context, builder, ref=c_array)
    out = cgutils.create_struct_proxy(sig.return_type)(context, builder)
    for name, _ in _ARRAY_FIELDS:
        setattr(out, name, getattr(exported, name))
    out.meminfo = meminfo
    return out._getvalue()
