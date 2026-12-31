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

"""Arrow ``Scalar`` values in compiled code.

A scalar arrives as its value, or as ``None`` when it is null, so the type is
an ``Optional`` of the value type an element of the same Arrow type reads as.
``is None`` refinement, casts and the ``Optional`` boxer therefore apply
unchanged.
"""

from __future__ import annotations

import functools

from llvmlite import ir
from numba import extending as nbext
from numba import types as nbt
from numba.core import cgutils
from numba.core.datamodel.models import OptionalModel
from numba.core.pythonapi import PythonAPI
from numba.core.typing.context import BaseContext as TypingContext

import pyarrow as pa

from ._utils import _arrow_type_to_nb_type, _is_var_width


class PyArrowScalarType(nbt.Optional):
    """One Arrow ``Scalar``: its value, or ``None`` when it is null.

    Parameters
    ----------
    arrow_type : pa.DataType
        Arrow type of the scalar.
    """

    def __init__(self, arrow_type: pa.DataType) -> None:
        self.arrow_type = arrow_type
        super().__init__(_arrow_type_to_nb_type(arrow_type))
        self.name = f"PyArrowScalar({arrow_type})"

    @property
    def key(self) -> tuple:
        return (self.type, self.arrow_type)


@functools.cache
def _scalar_type(arrow_type: pa.DataType) -> PyArrowScalarType:
    """One Numba type per Arrow type."""
    return PyArrowScalarType(arrow_type)


# the model manager looks types up by exact class, so this registration is
# required even though the type subclasses Optional
nbext.register_model(PyArrowScalarType)(OptionalModel)


@nbext.typeof_impl.register(pa.Scalar)
def typeof_scalar(val: pa.Scalar, c: TypingContext) -> PyArrowScalarType:
    if _is_var_width(val.type):
        raise TypeError(f"Unsupported PyArrow type {val.type}")
    return _scalar_type(val.type)


def _scalar_value(scalar: pa.Scalar) -> object:
    """The Python value of *scalar*: ``None`` when it is null."""
    if not scalar.is_valid:
        return None
    return scalar.as_py()


@nbext.unbox(PyArrowScalarType)
def unbox_scalar(typ: PyArrowScalarType, obj: ir.Value,
                 c: PythonAPI) -> nbext.NativeValue:
    """Unbox a ``pa.Scalar`` as its value, or ``None`` when it is null.

    Parameters
    ----------
    typ : PyArrowScalarType
        Numba type of the argument.
    obj : ir.Value
        The Python object to unbox.
    c : PythonAPI
        Numba's boxing and unboxing helpers.
    """
    slot = cgutils.alloca_once_value(
        c.builder, c.context.make_optional_none(c.builder, typ.type))
    # a NULL result means the Python helper raised, which sets the error
    error_ptr = cgutils.alloca_once_value(c.builder, cgutils.true_bit)

    fn_obj = c.pyapi.unserialize(c.pyapi.serialize_object(_scalar_value))
    pyval = c.pyapi.call_function_objargs(fn_obj, (obj,))
    c.pyapi.decref(fn_obj)
    with c.builder.if_then(cgutils.is_not_null(c.builder, pyval)):
        value = c.unbox(nbt.Optional(typ.type), pyval)
        c.builder.store(value.value, slot)
        c.builder.store(value.is_error, error_ptr)
        c.pyapi.decref(pyval)

    return nbext.NativeValue(c.builder.load(slot),
                             is_error=c.builder.load(error_ptr))
