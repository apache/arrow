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
NRT destructor, ``append``, ``reserve`` and ``finish``.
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
    _offsets_buffer_type,
    _offsets_type,
)
from .poolbuffer import (
    FINISHED,
    POOL,
    SIZE,
    append_ll,
    finish_ll,
    init_ll,
    release_ll,
    state_ptr,
)


def _builder_dtor(module: ir.Module) -> ir.Function:
    """Free every pool the builder still owns."""
    def emit(builder: ir.IRBuilder, payload: ir.Value) -> None:
        state = builder.bitcast(payload, BUILDER_STATE.as_pointer())
        for k in range(3):
            slot = cgutils.gep(builder, state, 0, 1, k)
            pool = builder.load(cgutils.gep(builder, slot, 0, POOL))
            with builder.if_then(cgutils.is_not_null(builder, pool)):
                builder.call(get_pyarrow_cpp_func(
                    builder, 'PyArrow_PoolBufferDestroy'), [pool])

    return nrt_dtor(module, '_pyarrow_numba_builder_dtor', emit)


# a plain lowering, not an @intrinsic: the model embeds pointers, which the
# intrinsic path cannot handle
def builder_ctor(context: BaseContext, builder: ir.IRBuilder,
                 sig: Signature, args: tuple[ir.Value, ...]) -> ir.Value:
    typ = sig.return_type
    meminfo, payload = nrt_alloc_ll(context, builder, BUILDER_STATE,
                                    _builder_dtor(builder.module))
    state = builder.bitcast(payload, BUILDER_STATE.as_pointer())
    out = cgutils.create_struct_proxy(typ)(context, builder)
    out.meminfo = meminfo
    out.null_count_ptr = cgutils.gep(builder, state, 0, 0)

    for name, buffer_type, k in typ.buffers:
        slot = cgutils.gep(builder, state, 0, 1, k)
        arrow_type = buffer_type.arrow_type
        # room for the leading zero offset, so seeding it cannot fail
        initial = arrow_type.byte_width if name == 'offsets_builder' else 0
        fn = get_pyarrow_cpp_func(builder, 'PyArrow_AllocatePoolBuffer')
        pool = builder.call(fn, [int64_t(initial)])
        with builder.if_then(cgutils.is_null(builder, pool)):
            # destroys the pools made so far
            context.nrt.decref(builder, MEMINFO, meminfo)
            _return_arrow_error_ll(context, builder)
        setattr(out, name, init_ll(context, builder, arrow_type, slot, pool))

    if _is_var_width(typ.arrow_type):
        # the leading offset, seeded once: every later entry follows the size
        offsets = _offsets_buffer_type(typ)
        append_ll(context, builder, offsets.arrow_type,
                  state_ptr(context, builder, offsets, out.offsets_builder),
                  ir.Constant(context.get_value_type(offsets.numba_type), 0))

    return out._getvalue()


for _builder_cls in ArrayBuilder.__subclasses__():
    nbext.type_callable(_builder_cls)(_builder_typer(_builder_cls.arrow_type))
    nbext.lower_builtin(_builder_cls)(builder_ctor)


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
        array_builder = context.make_helper(builder, sig.args[0], value=args[0])
        null_count = builder.load(array_builder.null_count_ptr)
        builder.store(builder.add(null_count,
                                  builder.zext(args[1], null_count.type)),
                      array_builder.null_count_ptr)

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
                builder.null_bitmap_builder.append(False)
                builder.offsets_builder.append(builder.data_builder.size)
                builder_increment_null_count(builder, True)
            return append_null

        if isinstance(value, nbt.Bytes):
            def append_bytes(builder, value):
                builder.data_builder.append_bytes(bytes_data(value), len(value))
                builder.null_bitmap_builder.append(True)
                builder.offsets_builder.append(builder.data_builder.size)
            return append_bytes

        if isinstance(value, StringViewType):
            def append_view(builder, value):
                if value.valid:
                    builder.data_builder.append_bytes(
                        string_view_data(value), value.end - value.start)
                else:
                    builder_increment_null_count(builder, True)
                builder.null_bitmap_builder.append(value.valid)
                builder.offsets_builder.append(builder.data_builder.size)
            return append_view

        return

    if value == nbt.none:
        # the data buffer still needs a placeholder of its own type
        element = builder.numba_type
        zero = (0.0 if isinstance(element, nbt.Float)
                else False if element == nbt.boolean else 0)

        def append_impl(builder, value):
            builder.null_bitmap_builder.append(False)
            builder.data_builder.append(zero)
            builder_increment_null_count(builder, True)
        return append_impl
    else:
        def append_impl(builder, value):
            builder.null_bitmap_builder.append(True)
            builder.data_builder.append(value)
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
    if _is_var_width(builder.arrow_type):
        def impl_var_width(builder, capacity):
            builder.null_bitmap_builder.reserve(capacity)
            builder.data_builder.reserve(capacity)
            builder.offsets_builder.reserve(capacity)
        return impl_var_width

    def impl(builder, capacity):
        builder.null_bitmap_builder.reserve(capacity)
        builder.data_builder.reserve(capacity)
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
    array_builder = context.make_helper(builder, typ, value=args[0])
    states = {k: state_ptr(context, builder, buffer_type,
                           getattr(array_builder, name))
              for name, buffer_type, k in typ.buffers}
    null_state = states[0]

    pool = builder.load(cgutils.gep(builder, null_state, 0, POOL))
    with builder.if_then(cgutils.is_null(builder, pool)):
        context.call_conv.return_user_exc(builder, RuntimeError, (FINISHED,))

    length = builder.load(cgutils.gep(builder, null_state, 0, SIZE))
    null_count = builder.load(array_builder.null_count_ptr)
    # exactly the buffers the type has, in Arrow order
    pools = [finish_ll(context, builder, buffer_type.arrow_type, states[k])
             for _, buffer_type, k in typ.buffers]

    # the array owns a struct of its own, in its own NRT payload
    array_type = _array_type(typ.arrow_type)
    meminfo, c_array = nrt_alloc_ll(
        context, builder, context.get_data_type(array_type),
        _array_dtor(builder.module))
    # the export owns the pools from here, even if it fails
    for state in states.values():
        release_ll(builder, state)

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
