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

"""Reading Arrow array elements in compiled code.

Indexing, ``len`` and ``is_valid``; the view a string or binary element is
read as; and ``decimal_to_float``.
"""

from __future__ import annotations

import operator
from collections.abc import Callable

import numpy as np
from llvmlite import ir
from numba import extending as nbext
from numba import types as nbt
from numba.core import cgutils
from numba.core.base import BaseContext
from numba.core.datamodel.manager import DataModelManager
from numba.core.pythonapi import PythonAPI
from numba.core.typing.context import BaseContext as TypingContext
from numba.core.typing.templates import Signature, signature

import pyarrow as pa

from ._utils import _is_var_width, int64_t
from .array import PyArrowArrayType


class StringViewType(nbt.Type):
    """A non-owning view of one string or binary element."""

    def __init__(self) -> None:
        super().__init__(name="ArrowStringView")


@nbext.register_model(StringViewType)
class StringViewModel(nbext.models.StructModel):
    """chars/start/end: a byte range inside the array's data buffer.

    Parameters
    ----------
    dmm : DataModelManager
        Numba data model manager.
    fe_type : nbt.Type
        Numba type this model describes.
    """

    def __init__(self, dmm: DataModelManager, fe_type: nbt.Type) -> None:
        super().__init__(dmm, fe_type, [
            ("chars", nbt.CPointer(nbt.uint8)), ("start", nbt.int64),
            ("end", nbt.int64), ("valid", nbt.boolean)])


for _field in ("chars", "start", "end", "valid"):
    nbext.make_attribute_wrapper(StringViewType, _field, _field)


@nbext.intrinsic
def ll_array_is_null(
    typingctx: TypingContext, arr_type: nbt.Type, index_type: nbt.Type
) -> tuple[Signature, Callable[..., ir.Value]] | None:
    if not isinstance(arr_type, PyArrowArrayType):
        return None

    def codegen(context, builder, signature, args):
        array = context.make_helper(builder, arr_type, value=args[0])
        return _array_is_null_ll(builder, arr_type, array, args[1])

    return nbt.bool_(arr_type, nbt.int64), codegen


def _bit_ll(builder: ir.IRBuilder, buffer: ir.Value, bit_index: ir.Value,
            guard: ir.Value | None = None, wide: bool = False) -> ir.Value:
    """True when bit *bit_index* of *buffer* is set.

    Never loads past the end of a producer's unpadded buffer. *wide* reads the
    8-byte-aligned 64-bit word holding the bit, which lets LLVM vectorize a
    numeric loop with gathers; an aligned word cannot cross into the next
    page, and its bytes past the bitmap are never tested. Otherwise it reads
    the one byte holding the bit: a string or bool loop runs faster scalar
    than with the masked gathers LLVM would pick for it.
    *guard* selects the first word or byte when false: it keeps the load
    inside the single zero word a missing bitmap was replaced with (itself
    8-byte aligned).
    """
    word_t = ir.IntType(64) if wide else cgutils.int8_t
    shift = word_t.width.bit_length() - 1    # 6 for u64, 3 for i8
    position = bit_index
    words = buffer
    if wide:
        misalign = builder.and_(builder.ptrtoint(buffer, bit_index.type),
                                bit_index.type(7))
        words = builder.gep(buffer, [builder.neg(misalign)])
        position = builder.add(bit_index, builder.shl(misalign, bit_index.type(3)))
    word_index = builder.lshr(position, position.type(shift))
    if guard is not None:
        word_index = builder.select(guard, word_index, word_index.type(0))
    word = builder.load(cgutils.gep(
        builder, builder.bitcast(words, word_t.as_pointer()), word_index))
    within = builder.and_(position, position.type(word_t.width - 1))
    if word_t.width < within.type.width:
        within = builder.trunc(within, word_t)
    mask = builder.shl(word_t(1), within)
    return builder.icmp_unsigned("!=", builder.and_(word, mask), word_t(0))


def _array_is_null_ll(builder, arr_type, array, index):
    """True when element *index* is null; straight-line, no branch.

    The validity pointer is never null here (unbox substitutes a zero word for
    the slot a dense array leaves empty), so the bit load is unconditional and
    the ``null_count`` gate is a plain ``and``. *array* is the
    struct proxy.
    """
    if not arr_type.nullable:
        # no nulls: no load, no test, no branch
        return cgutils.false_bit

    has_nulls = builder.icmp_unsigned("!=", array.null_count,
                                      array.null_count.type(0))
    bitmap = builder.load(cgutils.gep(builder, array.buffers, 0, inbounds=True))

    bit_index = builder.add(array.offset, index)
    # var-width arrays map to uint8, which is no value of theirs to vectorize
    wide = (isinstance(arr_type.numba_type, nbt.Number)
            and not _is_var_width(arr_type.arrow_type))
    valid = _bit_ll(builder, bitmap, bit_index, guard=has_nulls, wide=wide)
    return builder.and_(has_nulls, builder.xor(valid, cgutils.true_bit))


def _load_value_ll(context: BaseContext, builder: ir.IRBuilder,
                   arr_type: PyArrowArrayType, array: type,
                   i: ir.Value) -> ir.Value:
    """The value at element *i* (offset already applied), read unconditionally."""
    data_buffer = builder.load(cgutils.gep(builder, array.buffers, 1, inbounds=True))
    numba_type = arr_type.numba_type

    if arr_type.arrow_type == pa.bool_():
        # bit-packed values: one bit per element, no byte per value
        return _bit_ll(builder, data_buffer, i)

    if pa.types.is_decimal(arr_type.arrow_type):
        # 128-bit little-endian two's complement, returned as (high, low):
        # exact, and tuple order compares like the value
        words = builder.bitcast(data_buffer, ir.IntType(64).as_pointer())
        pair = builder.mul(i, ir.Constant(i.type, 2))
        low = builder.load(cgutils.gep(builder, words, pair))
        high = builder.load(
            cgutils.gep(builder, words, builder.add(pair, ir.Constant(i.type, 1))))
        return context.make_tuple(builder, numba_type, [high, low])

    data_buffer = builder.bitcast(
        data_buffer, context.get_data_type(numba_type).as_pointer())
    return builder.load(cgutils.gep(builder, data_buffer, i))


def _string_range_ll(builder: ir.IRBuilder, arr_type: PyArrowArrayType,
                     array: type, i: ir.Value) -> tuple[ir.Value, ...]:
    """``(chars, start, end)`` of element *i*; offsets width from the type."""
    arrow_type = arr_type.arrow_type
    fixed_width = (arrow_type.byte_width
                   if pa.types.is_fixed_size_binary(arrow_type) else 0)
    if fixed_width:
        # fixed-size binary has no offsets buffer: [validity, data]
        chars = builder.load(cgutils.gep(builder, array.buffers, 1, inbounds=True))
        start = builder.mul(i, ir.Constant(i.type, fixed_width))
        return chars, start, builder.add(start, ir.Constant(i.type, fixed_width))

    # string/binary: [validity, offsets, data]
    wide = (pa.types.is_large_string(arrow_type)
            or pa.types.is_large_binary(arrow_type))
    off_t = ir.IntType(64 if wide else 32)
    offsets = builder.load(cgutils.gep(builder, array.buffers, 1, inbounds=True))
    chars = builder.load(cgutils.gep(builder, array.buffers, 2, inbounds=True))
    offsets = builder.bitcast(offsets, off_t.as_pointer())
    start = builder.load(cgutils.gep(builder, offsets, i))
    end = builder.load(cgutils.gep(builder, offsets, builder.add(i, i.type(1))))
    return chars, builder.sext(start, int64_t), builder.sext(end, int64_t)


@nbext.intrinsic
def ll_array_get(typingctx: TypingContext, arr_type: nbt.Type,
                 index_type: nbt.Type
                 ) -> tuple[Signature, Callable[..., ir.Value]] | None:
    """Element *index*: an ``Optional`` value, or a ``StringView`` for strings.

    A fixed-width data buffer has a slot per element whether or not that
    element is null, so the load can sit outside the null test.

    Parameters
    ----------
    typingctx : TypingContext
        Numba typing context.
    arr_type : nbt.Type
        Numba type of the array.
    index_type : nbt.Type
        Numba type of the index.
    """
    if not isinstance(arr_type, PyArrowArrayType):
        return None
    var_width = _is_var_width(arr_type.arrow_type)
    result_type = (StringViewType() if var_width
                   else nbt.Optional(arr_type.numba_type))
    sig = result_type(arr_type, nbt.int64)

    def codegen(context, builder, signature, args):
        arr_val, index = args
        array = context.make_helper(builder, arr_type, value=arr_val)
        i = builder.add(array.offset, index)
        is_null = _array_is_null_ll(builder, arr_type, array, index)

        out = context.make_helper(builder, signature.return_type)
        out.valid = builder.xor(is_null, cgutils.true_bit)
        if var_width:
            out.chars, out.start, out.end = _string_range_ll(
                builder, arr_type, array, i)
        else:
            out.data = _load_value_ll(context, builder, arr_type, array, i)
        return out._getvalue()

    return sig, codegen


@nbext.intrinsic
def string_view_data(typingctx: TypingContext, view_type: nbt.Type) -> object:
    """The first byte of a view, so a builder can copy the range in one call.

    Parameters
    ----------
    typingctx : TypingContext
        Numba typing context.
    view_type : nbt.Type
        Numba type of the view.
    """

    def codegen(context, builder, signature, args):
        view = context.make_helper(builder, view_type, value=args[0])
        return builder.gep(view.chars, [view.start])

    return signature(nbt.voidptr, view_type), codegen


@nbext.box(StringViewType)
def box_string_view(typ: StringViewType, val: ir.Value, c: PythonAPI) -> ir.Value:
    """Box a view as ``bytes``, one copy of the element, or ``None`` if null.

    Parameters
    ----------
    typ : StringViewType
        Numba type of the value.
    val : ir.Value
        LLVM value to box.
    c : PythonAPI
        Numba's boxing and unboxing helpers.
    """
    view = c.context.make_helper(c.builder, typ, value=val)
    out = cgutils.alloca_once(c.builder, c.pyapi.pyobj)
    with c.builder.if_else(view.valid) as (valid, null):
        with valid:
            c.builder.store(c.pyapi.bytes_from_string_and_size(
                c.builder.gep(view.chars, [view.start]),
                c.builder.sub(view.end, view.start)), out)
        with null:
            c.builder.store(c.pyapi.make_none(), out)
    return c.builder.load(out)


def decimal_to_float(words: tuple[int, int], scale: int) -> float:
    """A double for a ``(high, low)`` decimal128 value.

    Exact only to 53 bits, which is all a double holds; ``words`` itself is
    the exact value: ``high * 2**64 + low``, unscaled by ``scale``.

    Parameters
    ----------
    words : tuple[int, int]
        ``(high, low)`` words of the unscaled value, as ``a[i]`` returns them.
    scale : int
        Scale of the decimal type.
    """
    raise NotImplementedError("only callable from nopython code")


@nbext.overload(decimal_to_float)
def decimal_to_float_impl(words, scale):
    if not isinstance(words, nbt.BaseTuple) or len(words) != 2:
        return
    if not isinstance(scale, nbt.Integer):
        return

    def impl(words, scale):
        high, low = words
        # the halves separately would cancel to 0 for a value like -1, so the
        # 64-bit cases are converted from the low word alone
        if high == 0:
            unscaled = np.float64(low)
        elif high == -1 and low >= 9223372036854775808:
            unscaled = np.float64(np.int64(low))
        else:
            unscaled = np.float64(high) * 2.0**64 + np.float64(low)
        return unscaled * 10.0 ** (-scale)

    return impl


def string_len(view: object) -> int:
    """Byte length of a string view. Implemented in compiled code.

    Parameters
    ----------
    view : object
        Element of a string or binary array.
    """
    raise NotImplementedError("only callable from nopython code")


@nbext.overload(string_len)
def string_len_impl(view):
    if not isinstance(view, StringViewType):
        return

    def impl(view):
        return view.end - view.start

    return impl


def _checked_index(index: int, length: int) -> int:
    """*index*, normalised and range-checked. Implemented in compiled code."""
    raise NotImplementedError("only callable from nopython code")


@nbext.overload(_checked_index, inline="always")
def _checked_index_impl(index, length):
    if not isinstance(index, nbt.Integer):
        raise nbt.TypingError("array indices must be integers")
    if not isinstance(length, nbt.Integer):
        return

    def impl(index, length):
        i = index if index >= 0 else index + length
        if i < 0 or i >= length:
            raise IndexError("Arrow array index out of range")
        return i

    return impl


@nbext.overload(operator.getitem, inline="always")
def array_getitem(arr, index):
    if not isinstance(arr, PyArrowArrayType):
        return

    def impl(arr, index):
        return ll_array_get(arr, _checked_index(index, arr.length))

    return impl


def is_valid(arr: object, index: int) -> bool:
    """True when element *index* is not null. Implemented in compiled code.

    Parameters
    ----------
    arr : object
        Arrow array.
    index : int
        Element index.
    """
    raise NotImplementedError("only callable from nopython code")


@nbext.overload(is_valid, inline="always")
def is_valid_impl(arr, index):
    if not isinstance(arr, PyArrowArrayType):
        return

    def impl(arr, index):
        return not ll_array_is_null(arr, _checked_index(index, arr.length))

    return impl


@nbext.overload(len, inline="always")
def array_len(arr):
    if not isinstance(arr, PyArrowArrayType):
        return

    def impl(arr):
        return arr.length

    return impl
