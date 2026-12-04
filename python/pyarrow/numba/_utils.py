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

from __future__ import annotations

import ctypes
import functools
from collections.abc import Callable

import llvmlite.binding
from llvmlite import ir
from numba import types as nbt
from numba.core import cgutils
from numba.core.base import BaseContext

import pyarrow as pa

from ._capsule import _protocol_of
from ._capsule import no_protocol as _no_protocol


def array_from(obj: object) -> pa.Array:
    """A ``pa.Array`` for *obj*, through the Arrow PyCapsule interface.

    Zero copy: the capsules hand over the producer's buffers. Producers that
    only implement ``__arrow_c_stream__`` (polars, duckdb) are read as a
    one-column table; a single-chunk column keeps the buffers.

    Parameters
    ----------
    obj : object
        Arrow PyCapsule producer.
    """
    if isinstance(obj, pa.Array):
        return obj
    protocol = _protocol_of(obj)
    if protocol == "__arrow_c_array__":
        return pa.Array._import_from_c_capsule(*getattr(obj, protocol)())
    if protocol is not None:
        # a stream of record batches (duckdb) or of arrays (polars); both
        # import zero copy, but combine_chunks() copies even for one chunk
        chunked = pa.chunked_array(obj)
        array = (chunked.chunk(0) if chunked.num_chunks == 1
                 else chunked.combine_chunks())
        if pa.types.is_struct(array.type):
            # a record-batch stream: one struct array, one column
            array = array.field(0)
        return array
    raise _no_protocol(obj)


def _is_var_width(ty: pa.DataType) -> bool:
    """True for string/binary types: elements are views, not scalars."""
    return (pa.types.is_string(ty) or pa.types.is_large_string(ty)
            or pa.types.is_binary(ty) or pa.types.is_large_binary(ty)
            or pa.types.is_fixed_size_binary(ty))


def _arrow_type_to_nb_type(ty: pa.DataType) -> nbt.Type:
    if pa.types.is_integer(ty):
        return nbt.Integer(str(ty), bitwidth=ty.bit_width,
                           signed=pa.types.is_signed_integer(ty))
    if pa.types.is_float32(ty):
        return nbt.float32
    if pa.types.is_float64(ty):
        return nbt.float64
    if _is_var_width(ty):
        # element reads go through StringViewType, there is no scalar type
        return nbt.uint8
    if pa.types.is_decimal(ty) and ty.bit_width == 128:
        # (high, low) of the 128-bit two's complement integer, exact;
        # use decimal_to_float() when a double is what you want
        return nbt.Tuple((nbt.int64, nbt.uint64))
    # temporal types are their storage integers: no unit conversion here
    if pa.types.is_date32(ty) or pa.types.is_time32(ty):
        return nbt.int32
    if (pa.types.is_date64(ty) or pa.types.is_time64(ty)
            or pa.types.is_timestamp(ty) or pa.types.is_duration(ty)):
        return nbt.int64
    if pa.types.is_boolean(ty):
        # bit-packed values: readable as validity, not as elements
        return nbt.boolean
    raise TypeError(f'Unsupported PyArrow type {ty}')


class ArrowValueType(nbt.Type):
    """A Numba type carrying an Arrow type and the Numba type of one value.

    Parameters
    ----------
    arrow_type : pa.DataType
        Arrow type of the values.
    name : str
        Numba type name.
    """

    def __init__(self, arrow_type: pa.DataType, name: str) -> None:
        self.arrow_type = arrow_type
        self.numba_type = _arrow_type_to_nb_type(arrow_type)
        super().__init__(name=name)


# a MemInfoPointer of void: the payload's layout is read by the codegen
MEMINFO = nbt.MemInfoPointer(nbt.voidptr)


def nrt_dtor(module: ir.Module, name: str, emit: Callable[..., None]) -> ir.Function:
    """Define ``name`` once per module: the destructor of this package's payloads.

    *emit* writes the body, given the builder and the payload pointer. The
    signature is the one NRT calls a destructor with; the last two arguments
    are the size and the MemInfo, which nothing here needs.

    Parameters
    ----------
    module : ir.Module
        LLVM module to define the destructor in.
    name : str
        Symbol name of the destructor.
    emit : Callable[..., None]
        Emits the destructor body, given an IR builder and the payload pointer.
    """
    fnty = ir.FunctionType(ir.VoidType(),
                           [cgutils.voidptr_t, cgutils.intp_t,
                            cgutils.voidptr_t])
    fn = cgutils.get_or_insert_function(module, fnty, name)
    if fn.is_declaration:
        fn.linkage = "linkonce_odr"
        builder = ir.IRBuilder(fn.append_basic_block())
        emit(builder, fn.args[0])
        builder.ret_void()
    return fn


def nrt_alloc_ll(context: BaseContext, builder: ir.IRBuilder,
                 payload_type: ir.Type,
                 dtor: ir.Function) -> tuple[ir.Value, ir.Value]:
    """Allocate a zero-filled NRT payload; returns ``(meminfo, payload_ptr)``.

    Parameters
    ----------
    context : BaseContext
        Numba target context.
    builder : ir.IRBuilder
        LLVM IR builder at the insertion point.
    payload_type : ir.Type
        LLVM type of the payload.
    dtor : ir.Function
        Destructor called on the payload when it is freed.
    """
    size = context.get_constant(nbt.uintp, context.get_abi_sizeof(payload_type))
    meminfo = context.nrt.meminfo_alloc_dtor_unchecked(
        builder, size, builder.bitcast(dtor, cgutils.voidptr_t))
    with builder.if_then(cgutils.is_null(builder, meminfo), likely=False):
        context.call_conv.return_user_exc(
            builder, MemoryError, ("pyarrow.numba: out of memory",))
    payload = builder.bitcast(context.nrt.meminfo_data(builder, meminfo),
                              payload_type.as_pointer())
    builder.store(ir.Constant(payload_type, None), payload)
    return meminfo, payload


def _return_arrow_error_ll(context: BaseContext,
                           builder: ir.IRBuilder) -> None:
    """Propagate a C++-set Python error, marking its exit for NRT pruning."""
    # RETCODE_EXC preserves the pending Python exception and ignores excinfo;
    # the marker is what tells Numba's refcount optimizer this block raises.
    excptr = context.call_conv._get_excinfo_argument(builder.function)
    store = builder.store(ir.Constant(excptr.type.pointee, None), excptr)
    store.set_metadata(
        "numba_exception_output",
        builder.module.add_metadata([ir.IntType(1)(1)]),
    )
    context.call_conv.return_exc(builder)


int64_t = ir.IntType(64)

pyarrow_cpp_funcs = {
    'PyArrow_AllocatePoolBuffer': ir.FunctionType(cgutils.voidptr_t, [int64_t]),
    'PyArrow_PoolBufferReserve': ir.FunctionType(
        cgutils.int32_t, [cgutils.voidptr_t, int64_t]),
    'PyArrow_PoolBufferResizeExactly': ir.FunctionType(
        cgutils.int32_t, [cgutils.voidptr_t, int64_t]),
    'PyArrow_PoolBufferDestroy': ir.FunctionType(
        ir.VoidType(), [cgutils.voidptr_t]),
    'PyArrow_MakeAndExportArray': ir.FunctionType(
        cgutils.int32_t, [cgutils.int32_t, int64_t, int64_t, cgutils.int32_t,
                          cgutils.voidptr_t.as_pointer(), cgutils.voidptr_t]),
    'PyArrow_ReleaseArray': ir.FunctionType(ir.VoidType(), [cgutils.voidptr_t]),
}


@functools.cache
def get_pyarrow_dll() -> ctypes.CDLL:
    """The handle every ``PyArrow_*`` symbol resolves through.

    ``pyarrow.lib`` itself, not a fresh ``CDLL`` of ``libarrow_python.so``: a
    wheel ships that file and a versioned copy next to it, and ``pyarrow.lib``
    is linked against the versioned one. Opening it by name would map a second
    copy and give out pointers from the wrong one.
    """
    dll = ctypes.CDLL(pa.lib.__file__)
    # symbols must be registered before the first compilation in this process
    for func_name in pyarrow_cpp_funcs:
        llvmlite.binding.add_symbol(
            func_name, ctypes.cast(dll[func_name], ctypes.c_void_p).value)
    return dll


get_pyarrow_dll()  # registers the symbols before the first compilation


def get_pyarrow_cpp_func(builder: ir.IRBuilder,
                         func_name: str) -> ir.Function:
    return cgutils.get_or_insert_function(
        builder.module, pyarrow_cpp_funcs[func_name], func_name)
