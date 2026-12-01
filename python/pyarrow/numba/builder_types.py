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

"""Array builders: the Python classes, the Numba type, and the typing rules.

Separate from the code generation so the type layer can be read without the
LLVM. A builder owns its buffers through an NRT payload; the layout and the
code that reads it are in ``builder``.
"""

from __future__ import annotations

from collections.abc import Callable

from llvmlite import ir
from numba import extending as nbext
from numba import types as nbt
from numba.core.typing.context import BaseContext as TypingContext
from numba.core.typing.templates import (
    AttributeTemplate,
    bound_function,
    infer_getattr,
    signature,
)

import pyarrow as pa

from ._utils import MEMINFO, ArrowValueType, _is_var_width, int64_t
from .array import _array_type
from .poolbuffer import BUFFER_STATE, TypedBufferBuilderType


def _data_buffer_type(arrow_type: pa.DataType) -> pa.DataType:
    """What a builder appends into: raw bytes for var-width types.

    ``pa.string().byte_width`` raises ``ValueError``, so the payload buffer of
    a var-width builder is typed ``uint8``.
    """
    return pa.uint8() if _is_var_width(arrow_type) else arrow_type


def _offsets_type(arrow_type: pa.DataType) -> pa.DataType:
    """``int64`` offsets for the ``large_*`` types, ``int32`` otherwise."""
    return (pa.int64()
            if arrow_type in (pa.large_string(), pa.large_binary())
            else pa.int32())


class ArrayBuilder:
    """A builder's Python face: a typing stand-in, usable only inside @njit."""

    arrow_type: pa.DataType


def _builder_class(name: str, arrow_type: pa.DataType) -> type[ArrayBuilder]:
    return type(name, (ArrayBuilder,), {"arrow_type": arrow_type})


Int8Builder = _builder_class("Int8Builder", pa.int8())
Int16Builder = _builder_class("Int16Builder", pa.int16())
Int32Builder = _builder_class("Int32Builder", pa.int32())
Int64Builder = _builder_class("Int64Builder", pa.int64())
UInt8Builder = _builder_class("UInt8Builder", pa.uint8())
UInt16Builder = _builder_class("UInt16Builder", pa.uint16())
UInt32Builder = _builder_class("UInt32Builder", pa.uint32())
UInt64Builder = _builder_class("UInt64Builder", pa.uint64())
Float32Builder = _builder_class("Float32Builder", pa.float32())
Float64Builder = _builder_class("Float64Builder", pa.float64())
BoolBuilder = _builder_class("BoolBuilder", pa.bool_())
StringBuilder = _builder_class("StringBuilder", pa.string())
LargeStringBuilder = _builder_class("LargeStringBuilder", pa.large_string())
BinaryBuilder = _builder_class("BinaryBuilder", pa.binary())
LargeBinaryBuilder = _builder_class("LargeBinaryBuilder", pa.large_binary())


class ArrayBuilderType(ArrowValueType):

    def __init__(self, value_type: pa.DataType):
        super().__init__(value_type, f'ArrayBuilderType({value_type})')
        # Arrow buffer order, one slot per buffer the type actually has: a
        # fixed-width builder has no offsets buffer. The third element is the
        # buffer's slot in BUILDER_STATE, which is always three slots wide, so
        # the payload layout does not depend on the type.
        buffers = [('null_bitmap_builder', TypedBufferBuilderType(pa.bool_()), 0)]
        if _is_var_width(value_type):
            buffers.append(('offsets_builder',
                            TypedBufferBuilderType(_offsets_type(value_type)), 1))
        buffers.append(('data_builder',
                        TypedBufferBuilderType(_data_buffer_type(value_type)),
                        2))
        self.buffers = tuple(buffers)
        self.array_type = _array_type(value_type, True, owned=True)


# one typer per class: the Arrow type is baked in, since PyArrow's own types
# are not Numba types
def _builder_typer(arrow_type: pa.DataType
                   ) -> Callable[[TypingContext], Callable[[], nbt.Type]]:
    def type_callable(context):
        return lambda: ArrayBuilderType(arrow_type)
    return type_callable


@infer_getattr
class ArrayBuilderAttribute(AttributeTemplate):
    key = ArrayBuilderType

    @bound_function("ArrayBuilder.finish")
    def resolve_finish(self, buffer_builder, args, kws):
        if args or kws:
            return
        return signature(buffer_builder.array_type)


for _name in ('null_bitmap_builder', 'offsets_builder', 'data_builder'):
    nbext.make_attribute_wrapper(ArrayBuilderType, _name, _name)


# {null_count, [validity, offsets, data]}: the payload of an ArrayBuilder
BUILDER_STATE = ir.LiteralStructType(
    [int64_t, ir.ArrayType(BUFFER_STATE, 3)])


def _offsets_buffer_type(typ: ArrayBuilderType) -> TypedBufferBuilderType:
    return next(buffer_type for name, buffer_type, _ in typ.buffers
                if name == 'offsets_builder')


@nbext.register_model(ArrayBuilderType)
class ArrayBuilderModel(nbext.models.StructModel):

    def __init__(self, dmm, fe_type):
        members = [('meminfo', MEMINFO)]
        members += [(name, buffer_type)
                    for name, buffer_type, _ in fe_type.buffers]
        members.append(('null_count_ptr', nbt.CPointer(nbt.int64)))
        super().__init__(dmm, fe_type, members)
