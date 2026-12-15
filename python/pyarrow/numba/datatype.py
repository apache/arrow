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

"""Arrow ``DataType`` values in compiled code.

A data type is a compile-time constant: it is carried by the Numba type
itself, so ``==`` and ``!=`` fold and unboxing hands the code no runtime
value. Boxing returns the same pyarrow ``DataType`` the type was made from.
"""

from __future__ import annotations

import functools
import operator

from llvmlite import ir
from numba import extending as nbext
from numba import types as nbt
from numba.core.pythonapi import PythonAPI
from numba.core.typing.context import BaseContext as TypingContext
from numba.core.typing.templates import Signature

import pyarrow as pa

from .array import PyArrowArrayType


class PyArrowDataTypeType(nbt.Type):
    """A Numba type standing for one Arrow ``DataType``.

    Parameters
    ----------
    arrow_type : pa.DataType
        The Arrow type this Numba type denotes.
    """

    def __init__(self, arrow_type: pa.DataType) -> None:
        self.arrow_type = arrow_type
        super().__init__(name=f"PyArrowDataType({arrow_type})")

    @property
    def key(self) -> pa.DataType:
        return self.arrow_type


@functools.cache
def _datatype_type(arrow_type: pa.DataType) -> PyArrowDataTypeType:
    """One Numba type per Arrow type."""
    return PyArrowDataTypeType(arrow_type)


nbext.register_model(PyArrowDataTypeType)(nbext.models.OpaqueModel)


@nbext.typeof_impl.register(pa.DataType)
def typeof_datatype(val: pa.DataType, c: TypingContext) -> PyArrowDataTypeType:
    return _datatype_type(val)


@nbext.unbox(PyArrowDataTypeType)
def unbox_datatype(typ: PyArrowDataTypeType, obj: ir.Value,
                   c: PythonAPI) -> nbext.NativeValue:
    """Unbox a ``pa.DataType`` as a null pointer: the type is in the signature.

    Parameters
    ----------
    typ : PyArrowDataTypeType
        Numba type of the argument.
    obj : ir.Value
        The Python object to unbox.
    c : PythonAPI
        Numba's boxing and unboxing helpers.
    """
    return nbext.NativeValue(c.context.get_constant_null(typ))


@nbext.box(PyArrowDataTypeType)
def box_datatype(typ: PyArrowDataTypeType, val: ir.Value,
                 c: PythonAPI) -> ir.Value:
    """Box a data type as the pyarrow object it stands for.

    Parameters
    ----------
    typ : PyArrowDataTypeType
        Numba type of the value.
    val : ir.Value
        LLVM value to box.
    c : PythonAPI
        Numba's boxing and unboxing helpers.
    """
    return c.pyapi.unserialize(c.pyapi.serialize_object(typ.arrow_type))


@nbext.intrinsic
def _array_datatype(
    typingctx: TypingContext, arr: nbt.Type
) -> tuple[Signature, object] | None:
    """The Arrow type of an array, as its compile-time Numba type."""
    if not isinstance(arr, PyArrowArrayType):
        return None

    def codegen(context, builder, signature, args):
        return context.get_constant_null(signature.return_type)

    return _datatype_type(arr.arrow_type)(arr), codegen


@nbext.overload_attribute(PyArrowArrayType, "type")
def array_type(arr):
    return lambda arr: _array_datatype(arr)


@nbext.overload(operator.eq)
def datatype_eq(a, b):
    if not (isinstance(a, PyArrowDataTypeType)
            and isinstance(b, PyArrowDataTypeType)):
        return
    same = a.arrow_type == b.arrow_type    # known at compile time

    def impl(a, b):
        return same

    return impl


@nbext.overload(operator.ne)
def datatype_ne(a, b):
    if not (isinstance(a, PyArrowDataTypeType)
            and isinstance(b, PyArrowDataTypeType)):
        return
    different = a.arrow_type != b.arrow_type    # known at compile time

    def impl(a, b):
        return different

    return impl
