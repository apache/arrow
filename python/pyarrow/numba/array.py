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

"""Arrow ``Array`` support: typing, data model, unboxing and boxing.

An array is unboxed as the C ``ArrowArray`` struct itself (by value), so the
compiled code reads a producer's buffers without pyarrow building anything.
The struct carries the producer's release callback; the unbox cleanup calls it
when the call returns.
"""

from __future__ import annotations

import functools

from llvmlite import ir
from numba import extending as nbext
from numba import types as nbt
from numba.core import cgutils
from numba.core.base import BaseContext
from numba.core.datamodel.manager import DataModelManager
from numba.core.pythonapi import PythonAPI
from numba.core.typing.context import BaseContext as TypingContext

import pyarrow as pa

from ._capsule import dtype_of, num_buffers, take_array_into
from ._utils import MEMINFO, ArrowValueType, get_pyarrow_cpp_func, int64_t, nrt_dtor


class PyArrowArrayType(ArrowValueType):
    def __init__(self, type: pa.DataType, nullable: bool = True,
                 owned: bool = False) -> None:
        name = f"PyArrowArray({type}{', built' if owned else ''})"
        super().__init__(type, name)
        # decides whether the null test is emitted at all, so it is part of the
        # type; producers that cannot say cheaply leave it True and pay the test
        self.nullable = nullable
        # a built array: its C struct lives in an NRT payload, NRT releases it,
        # and boxing hands the struct to pyarrow
        self.owned = owned

    @property
    def key(self) -> tuple:
        return (self.name, self.nullable)


@functools.cache
def _array_type(arrow_type: pa.DataType, nullable: bool = True,
                owned: bool = False) -> PyArrowArrayType:
    """One Numba type per (Arrow type, nullability, ownership)."""
    return PyArrowArrayType(arrow_type, nullable, owned)


@nbext.typeof_impl.register(pa.Array)
def typeof_array(val: object, c: TypingContext) -> PyArrowArrayType:
    return _array_type(val.type, val.null_count != 0)


def register_producer(cls: type) -> type:
    """Let ``@njit`` accept arrays of *cls* via the Arrow PyCapsule interface.

    Call once per producer class before compiling::

        register_producer(polars.Series)

    The type is derived from the producer's own dtype, so a producer of a
    supported Arrow type needs no further setup.
    """

    @nbext.typeof_impl.register(cls)
    def typeof_producer(val, c):
        return _array_type(dtype_of(val))

    return cls


for _field in ("length", "null_count", "offset"):
    nbext.make_attribute_wrapper(PyArrowArrayType, _field, _field)


# The C ABI's ten fields; _capsule.ArrowArray is the authority. Everything is
# word-sized, so a mismatch only shows up as wrong data, not a crash.
_ARRAY_FIELDS = (
    ("length", nbt.int64),
    ("null_count", nbt.int64),
    ("offset", nbt.int64),
    ("n_buffers", nbt.int64),
    ("n_children", nbt.int64),
    ("buffers", nbt.CPointer(nbt.CPointer(nbt.uint8))),
    ("children", nbt.CPointer(nbt.CPointer(nbt.uint8))),
    ("dictionary", nbt.CPointer(nbt.uint8)),
    ("release_cb", nbt.CPointer(nbt.uint8)),
    ("private_data", nbt.CPointer(nbt.uint8)),
)
_RELEASE_FIELD = [name for name, _ in _ARRAY_FIELDS].index("release_cb")


@nbext.register_model(PyArrowArrayType)
class ArrayModel(nbext.models.StructModel):
    def __init__(self, dmm: DataModelManager, fe_type: PyArrowArrayType) -> None:
        # the C struct, by value: unboxing fills it in place. A built
        # array's own struct is in its NRT payload (see ``owned``); these
        # fields copy it.
        members = list(_ARRAY_FIELDS)
        if fe_type.owned:
            members.append(("meminfo", MEMINFO))
        super().__init__(dmm, fe_type, members)


def _release_ll(builder: ir.IRBuilder, struct_ptr: ir.Value) -> None:
    """Release the buffers a struct at *struct_ptr* owns, if any."""
    fn = get_pyarrow_cpp_func(builder, "PyArrow_ReleaseArray")
    builder.call(fn, [builder.bitcast(struct_ptr, cgutils.voidptr_t)])


def _array_dtor(module: ir.Module) -> ir.Function:
    """The destructor of a built array's payload: release, unless boxed."""
    return nrt_dtor(module, "_pyarrow_numba_array_dtor", _release_ll)


def _call_ll(c: PythonAPI, func: object, addr: ir.Value, dtype: pa.DataType,
             *objs: ir.Value) -> ir.Value:
    """Call ``func(*objs, addr, dtype)``; returns the result (NULL on error)."""
    addr_obj = c.pyapi.long_from_unsigned_int(
        c.builder.ptrtoint(addr, cgutils.intp_t))
    fn_obj = c.pyapi.unserialize(c.pyapi.serialize_object(func))
    dtype_obj = c.pyapi.unserialize(c.pyapi.serialize_object(dtype))
    ret = c.pyapi.call_function_objargs(fn_obj, (*objs, addr_obj, dtype_obj))
    c.pyapi.decref(fn_obj)
    c.pyapi.decref(dtype_obj)
    c.pyapi.decref(addr_obj)
    return ret


def _safe_buffers_ll(context: BaseContext, builder: ir.IRBuilder,
                     array: type, n_buffers: int) -> None:
    """Copy the buffer pointers, putting a zero word where Arrow has none.

    A dense array leaves ``buffers[0]`` null. Pointing our copy at zeroed
    memory makes the per-element bitmap load unconditional; ``null_count``
    then decides if the bit counts.
    No validity buffer means no nulls, so ``null_count`` is set to 0 there:
    a producer may leave it -1 ("not computed"), and the null test would then
    read bits past the single zero word.
    """
    ptr_t = context.get_value_type(nbt.uint8).as_pointer()
    source = array.buffers
    copy = cgutils.alloca_once(builder, ptr_t, size=n_buffers)
    zero_word = cgutils.alloca_once(builder, ir.IntType(64), zfill=True)
    zero_ptr = builder.bitcast(zero_word, ptr_t)

    has_source = cgutils.is_not_null(builder, source)
    with builder.if_then(has_source):
        for i in range(n_buffers):
            pointer = builder.load(cgutils.gep(builder, source, i))
            builder.store(builder.select(cgutils.is_not_null(builder, pointer),
                                         pointer, zero_ptr),
                          cgutils.gep(builder, copy, i))
        bitmap = builder.load(cgutils.gep(builder, source, 0))
        array.null_count = builder.select(cgutils.is_null(builder, bitmap),
                                          array.null_count.type(0),
                                          array.null_count)

    # a failed export leaves no buffers: keep the null pointer, the caller is
    # raising anyway
    array.buffers = builder.select(has_source, copy, source)


def _export_into_ll(c: PythonAPI, obj: ir.Value, addr: ir.Value,
                    array_type: PyArrowArrayType, is_error_ptr: ir.Value) -> None:
    """Emit ``take_array_into(obj, addr, dtype)``; flag a NULL result."""
    dtype = array_type.arrow_type
    ret = _call_ll(c, take_array_into, addr, dtype, obj)
    with c.builder.if_then(cgutils.is_null(c.builder, ret)):
        c.builder.store(cgutils.true_bit, is_error_ptr)
    c.pyapi.decref(ret)       # Py_DecRef ignores NULL

    # the slot now holds the producer's struct: make its null buffer slots safe
    proxy = c.context.make_helper(c.builder, array_type, ref=addr)
    _safe_buffers_ll(c.context, c.builder, proxy, num_buffers(dtype))


@nbext.unbox(PyArrowArrayType)
def unbox_array(
    typ: PyArrowArrayType, obj: ir.Value, c: PythonAPI
) -> nbext.NativeValue:
    """
    Unbox a pa.Array object as a ArrowArray struct wrapper.

    Parameters
    ----------
    typ : PyArrowArrayType
        Numba type of the argument.
    obj : ir.Value
        The Python object to unbox.
    c : PythonAPI
        Numba's boxing and unboxing helpers.
    """
    is_error_ptr = cgutils.alloca_once_value(c.builder, cgutils.false_bit)
    c_array = cgutils.create_struct_proxy(typ)(c.context, c.builder)
    _export_into_ll(c, obj, c_array._getpointer(), typ, is_error_ptr)

    def cleanup():
        _release_ll(c.builder, c_array._getpointer())

    return nbext.NativeValue(
        c_array._getvalue(), cleanup=cleanup, is_error=c.builder.load(is_error_ptr)
    )


@nbext.box(PyArrowArrayType)
def box_array(typ: PyArrowArrayType, val: ir.Value, c: PythonAPI) -> ir.Value:
    """Box a built array: hand its owned struct to pyarrow.

    Only structs created inside compiled code (a builder's ``finish()``) may be
    boxed. An array that came from an *argument* has no owned struct: pyarrow's
    import would keep pointing at the argument, and unboxing's cleanup releases
    the buffers the returned array still reads.

    Parameters
    ----------
    typ : PyArrowArrayType
        Numba type of the value.
    val : ir.Value
        LLVM value to box.
    c : PythonAPI
        Numba's boxing and unboxing helpers.
    """
    if not typ.owned:
        raise NotImplementedError(
            "cannot return an Arrow array argument from compiled code: its "
            "buffers are released when the call returns; build a new array "
            "instead")
    c_array = c.context.make_helper(c.builder, typ, value=val)
    payload = c.context.nrt.meminfo_data(c.builder, c_array.meminfo)
    ret_ptr = cgutils.alloca_once_value(c.builder, c.pyapi.get_null_object())
    # the first boxing moves the struct to pyarrow, which clears its release
    release = c.builder.load(c.builder.gep(
        c.builder.bitcast(payload, cgutils.voidptr_t.as_pointer()),
        [int64_t(_RELEASE_FIELD)]))
    with c.builder.if_else(cgutils.is_null(c.builder, release),
                           likely=False) as (moved, owned):
        with moved:
            c.pyapi.err_set_string(
                "PyExc_RuntimeError",
                "a built Arrow array can be returned to Python only once")
        with owned:
            c.builder.store(
                _call_ll(c, pa.Array._import_from_c, payload, typ.arrow_type),
                ret_ptr)
    ret = c.builder.load(ret_ptr)
    # the struct now belongs to pyarrow: drop this array's native reference
    c.context.nrt.decref(c.builder, typ, val)
    return ret
