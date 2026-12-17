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

import llvmlite.binding
from llvmlite import ir
from numba import types as nbt
from numba.core import cgutils

import pyarrow as pa


def _is_var_width(ty: pa.DataType) -> bool:
    """True for string/binary types: elements are views, not scalars."""
    return (pa.types.is_string(ty) or pa.types.is_large_string(ty)
            or pa.types.is_binary(ty) or pa.types.is_large_binary(ty)
            or pa.types.is_fixed_size_binary(ty))


def _arrow_type_to_nb_type(ty: pa.DataType) -> nbt.Type:
    if pa.types.is_integer(ty):
        return getattr(nbt, str(ty))     # int8 .. uint64 share Numba's names
    if pa.types.is_float32(ty):
        return nbt.float32
    if pa.types.is_float64(ty):
        return nbt.float64
    if pa.types.is_boolean(ty):
        return nbt.boolean
    raise TypeError(f'Unsupported PyArrow type {ty}')


int64_t = ir.IntType(64)

pyarrow_cpp_funcs = {
    # PyObject*, n_buffers, out, buffers -> 1 filled / 0 generic / -1 error
    'PyArrow_BorrowArray': ir.FunctionType(
        cgutils.int32_t,
        [cgutils.voidptr_t, cgutils.int32_t, cgutils.voidptr_t,
         cgutils.voidptr_t],
    ),
}


def _register_symbols() -> None:
    """Let compiled code call every ``PyArrow_*`` helper.

    The symbols resolve through ``pyarrow.lib`` itself, not a fresh ``CDLL`` of
    ``libarrow_python.so``: a wheel ships that file and a versioned copy next
    to it, and ``pyarrow.lib`` is linked against the versioned one. Opening it
    by name would map a second copy and give out pointers from the wrong one.
    """
    dll = ctypes.CDLL(pa.lib.__file__)
    for func_name in pyarrow_cpp_funcs:
        llvmlite.binding.add_symbol(
            func_name, ctypes.cast(dll[func_name], ctypes.c_void_p).value)


_register_symbols()  # before the first compilation in this process


def get_pyarrow_cpp_func(builder: ir.IRBuilder,
                         func_name: str) -> ir.Function:
    return cgutils.get_or_insert_function(
        builder.module, pyarrow_cpp_funcs[func_name], func_name)
