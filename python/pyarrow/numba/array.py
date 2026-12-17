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
pyarrow's own arrays are borrowed: metadata and buffer addresses point at what
the argument owns, and ``release`` stays NULL.
"""

from __future__ import annotations

import functools

from llvmlite import ir
from numba import extending as nbext
from numba import types as nbt
from numba.core import cgutils
from numba.core.datamodel.manager import DataModelManager
from numba.core.pythonapi import PythonAPI
from numba.core.typing.context import BaseContext as TypingContext

import pyarrow as pa

from ._utils import _arrow_type_to_nb_type, get_pyarrow_cpp_func


class PyArrowArrayType(nbt.Type):
    def __init__(self, type: pa.DataType, nullable: bool = True) -> None:
        self.arrow_type = type
        # decides whether the null test is emitted at all, so it is part of the
        # type; producers that cannot say cheaply leave it True and pay the test
        self.nullable = nullable
        super().__init__(name=f"PyArrowArray({type})")

    @property
    def numba_type(self) -> nbt.Type:
        return _arrow_type_to_nb_type(self.arrow_type)

    @property
    def key(self) -> tuple:
        return (self.name, self.nullable)


@functools.cache
def _array_type(arrow_type: pa.DataType, nullable: bool = True) -> PyArrowArrayType:
    """One Numba type per (Arrow type, nullability)."""
    return PyArrowArrayType(arrow_type, nullable)


@nbext.typeof_impl.register(pa.Array)
def typeof_array(val: object, c: TypingContext) -> PyArrowArrayType:
    return _array_type(val.type, val.null_count != 0)


for _field in ("length", "null_count", "offset"):
    nbext.make_attribute_wrapper(PyArrowArrayType, _field, _field)


@nbext.overload(len, inline="always")
def array_len(arr):
    if not isinstance(arr, PyArrowArrayType):
        return

    def impl(arr):
        return arr.length

    return impl


# The C ABI's ten fields, in the order of ArrowArray in arrow/c/abi.h.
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


@nbext.register_model(PyArrowArrayType)
class ArrayModel(nbext.models.StructModel):
    def __init__(self, dmm: DataModelManager, fe_type: PyArrowArrayType) -> None:
        # the C struct, by value: unboxing fills it in place
        super().__init__(dmm, fe_type, list(_ARRAY_FIELDS))


def _export_into_ll(c: PythonAPI, obj: ir.Value, addr: ir.Value,
                    array_type: PyArrowArrayType, is_error_ptr: ir.Value) -> None:
    """Borrow *obj*'s struct into *addr*; flag an error.

    pyarrow's own array is borrowed with one C call: metadata plus buffer
    addresses, no per-argument Python helper, dtype or address boxing, and
    ``release`` stays NULL because the buffers belong to the argument, which
    outlives the call.
    """
    builder = c.builder
    dtype = array_type.arrow_type
    n_buffers = dtype.num_buffers
    ptr_t = c.context.get_value_type(nbt.uint8).as_pointer()
    # the slot the buffer pointers go in
    copy = cgutils.alloca_once(builder, ptr_t, size=n_buffers)

    borrow = get_pyarrow_cpp_func(builder, "PyArrow_BorrowArray")
    ret = builder.call(borrow, [
        builder.bitcast(obj, cgutils.voidptr_t),
        ir.Constant(cgutils.int32_t, n_buffers),
        builder.bitcast(addr, cgutils.voidptr_t),
        builder.bitcast(copy, cgutils.voidptr_t),
    ])
    with builder.if_then(builder.icmp_signed("<", ret, ret.type(0)),
                         likely=False):
        builder.store(cgutils.true_bit, is_error_ptr)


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

    return nbext.NativeValue(
        c_array._getvalue(), is_error=c.builder.load(is_error_ptr)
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
    raise NotImplementedError(
        "cannot return an Arrow array argument from compiled code: its "
        "buffers are released when the call returns; build a new array "
        "instead")
