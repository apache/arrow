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

"""Arrow ``Array`` support: typing, data model, and the read accessors.

An array is unboxed as the C ``ArrowArray`` struct itself (by value), so the
compiled code reads a producer's buffers without pyarrow building anything.
The struct carries the producer's release callback; the unbox cleanup calls it
when the call returns.
"""

from __future__ import annotations

import functools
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

from ._capsule import dtype_of, num_buffers, take_array_into
from ._utils import (
    MEMINFO,
    ArrowValueType,
    _is_var_width,
    get_pyarrow_cpp_func,
    int64_t,
    nrt_dtor,
)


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


class StringViewType(nbt.Type):
    """A non-owning view of one string or binary element."""

    def __init__(self) -> None:
        super().__init__(name="ArrowStringView")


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
        # The struct is by value: unboxing writes the producer's struct in
        # place and its cleanup releases the buffers. A *built* array owns a
        # struct too, and that one lives in an NRT payload, so it is not a
        # read-only copy: it is where finish() wrote it.
        members = list(_ARRAY_FIELDS)
        if fe_type.owned:
            # the C struct a built array owns lives in this NRT payload; its
            # destructor releases it. The fields above are a read-only copy.
            members.append(("meminfo", MEMINFO))
        super().__init__(dmm, fe_type, members)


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


def _safe_buffers_ll(
    context: BaseContext, builder: ir.IRBuilder, array: type, n_buffers: int,
    copy: ir.Value | None = None,
) -> None:
    """Copy the buffer pointers, putting a zero word where Arrow has none.

    A dense array leaves ``buffers[0]`` null. Pointing our copy at zeroed
    memory makes the per-element bitmap load unconditional; ``null_count``
    then decides if the bit counts.
    No validity buffer means no nulls, so ``null_count`` is set to 0 there:
    a producer may leave it -1 ("not computed"), and the null test would then
    read bits past the single zero word.

    *copy* is where the pointers go: by default a stack slot, which exists
    once per call site, so a caller exporting in a loop passes one per array.
    """
    ptr_t = context.get_value_type(nbt.uint8).as_pointer()
    source = array.buffers
    if copy is None:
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
                    array_type: PyArrowArrayType, is_error_ptr: ir.Value,
                    copy: ir.Value | None = None) -> None:
    """Emit ``take_array_into(obj, addr, dtype)``; flag a NULL result.

    *copy* is passed to ``_safe_buffers_ll``.
    """
    dtype = array_type.arrow_type
    ret = _call_ll(c, take_array_into, addr, dtype, obj)
    with c.builder.if_then(cgutils.is_null(c.builder, ret)):
        c.builder.store(cgutils.true_bit, is_error_ptr)
    c.pyapi.decref(ret)       # Py_DecRef ignores NULL

    # the slot now holds the producer's struct: make its null buffer slots safe
    proxy = c.context.make_helper(c.builder, array_type, ref=addr)
    _safe_buffers_ll(c.context, c.builder, proxy, num_buffers(dtype), copy)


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
    # _capsule.take_array_into moves the producer's ArrowArray into this
    # struct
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


@nbext.intrinsic
def ll_array_is_null(
    typingctx: TypingContext, arr_type: nbt.Type, index_type: nbt.Type
) -> tuple[Signature, Callable[..., ir.Value]] | None:
    if not isinstance(arr_type, PyArrowArrayType):
        return None

    def codegen(context, builder, signature, args):
        array = context.make_helper(builder, arr_type, value=args[0])
        return _array_is_null_ll(context, builder, arr_type, array, args[1])

    return nbt.bool_(arr_type, nbt.int64), codegen


def _bit_ll(builder: ir.IRBuilder, buffer: ir.Value, bit_index: ir.Value,
            word_t: ir.Type, guard: ir.Value | None = None) -> ir.Value:
    """True when bit *bit_index* of *buffer* is set.

    *guard* selects word 0 when false: it keeps the load inside the single
    zero word a missing bitmap was replaced with.
    """
    shift = word_t.width.bit_length() - 1    # 6 for u64, 3 for i8
    within = word_t.width - 1
    word_index = builder.lshr(bit_index, bit_index.type(shift))
    if guard is not None:
        word_index = builder.select(guard, word_index, word_index.type(0))
    word = builder.load(
        cgutils.gep(builder, builder.bitcast(buffer, word_t.as_pointer()),
                    word_index))
    mask = builder.shl(
        ir.Constant(word_t, 1),
        builder.trunc(builder.and_(bit_index, bit_index.type(within)), word_t),
    )
    return builder.icmp_unsigned(
        "!=", builder.and_(word, mask), ir.Constant(word_t, 0))


def _array_is_null_ll(context, builder, arr_type, array, index):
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

    numeric = isinstance(arr_type.numba_type, nbt.Number)
    word_t = ir.IntType(64) if numeric else cgutils.int8_t

    bit_index = builder.add(array.offset, index)
    valid = _bit_ll(builder, bitmap, bit_index, word_t, guard=has_nulls)
    return builder.and_(has_nulls, builder.xor(valid, cgutils.true_bit))


def _load_value_ll(context: BaseContext, builder: ir.IRBuilder,
                   arr_type: PyArrowArrayType, array: type,
                   i: ir.Value) -> ir.Value:
    """The value at element *i* (offset already applied), read unconditionally."""
    data_buffer = builder.load(cgutils.gep(builder, array.buffers, 1, inbounds=True))
    numba_type = arr_type.numba_type

    if arr_type.arrow_type == pa.bool_():
        # bit-packed values: one bit per element, no byte per value
        return _bit_ll(builder, data_buffer, i, cgutils.int8_t)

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
        is_null = _array_is_null_ll(context, builder, arr_type, array, index)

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
    if not isinstance(index, nbt.Integer) and index not in nbt.integer_domain:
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
