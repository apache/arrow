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

"""The Arrow C data interface: structs, capsules and buffer ownership."""

import ctypes
import gc
import weakref

import pytest

import pyarrow as pa

nb = pytest.importorskip("numba")
import numpy as np  # noqa: E402  (numba requires numpy)

from pyarrow.numba import _register, from_any, register_producer  # noqa: E402
from pyarrow.numba._capsule import (  # noqa: E402
    _DTYPE_CACHE,
    _DTYPE_CACHE_LIMIT,
    ArrowArray,
    ArrowArrayStream,
    ArrowSchema,
    _protocol_of,
    capsule_pointer,
    dtype_of,
    from_stream,
    release_struct,
    take,
    take_array_into,
)
from pyarrow.tests.numba_util import (  # noqa: E402
    ArrayProducer,
    StreamProducer,
    sum_and_nulls,
    total,
    valid_flags,
)

_register()


def _array_slot():
    """An ``ArrowArray`` the caller owns, released at the end of the test."""
    slot = ArrowArray()

    def release():
        release_struct(slot)

    return slot, release


def test_capsule_producer_is_read_without_materialising_it():
    """Unboxing fills the view from the capsule: no pa.Array per call."""
    array = pa.array([2, 3, None, 5])
    view = ArrowArray()
    take_array_into(ArrayProducer(array), ctypes.addressof(view), pa.int64())
    try:
        assert view.length == 4
        assert view.n_buffers == 2
        assert view.buffers[1] == array.buffers()[1].address    # zero copy
        assert view.release
    finally:
        release_struct(view)


def test_accepts_a_non_pyarrow_capsule_producer():
    array = pa.array([1, None, 3, 4])
    assert total(ArrayProducer(array)) == 8
    assert from_any(array) is array
    with pytest.raises(TypeError, match="implements neither"):
        from_any(object())


def test_take_moves_the_release_callback():
    source = pa.array([1, 2, 3])
    _, array_capsule = source.__arrow_c_array__()
    moved = take(ArrowArray, array_capsule, b"arrow_array")

    assert moved.length == 3
    assert moved.offset == 0
    assert moved.buffers[1]                  # data buffer, non-null
    assert moved.release                     # we own it now

    # the capsule's own struct was neutralised: dropping it must not free
    del array_capsule, source
    gc.collect()
    assert moved.length == 3                 # still readable, no crash
    release_struct(moved)


def test_multi_chunk_stream_raises_and_from_any_copies():
    table = pa.table({"x": pa.chunked_array([[1, 2], [3, 4]],
                                            type=pa.int64())})
    stream = StreamProducer(table)

    with pytest.raises(TypeError, match="more than one chunk"):
        total(stream)

    assert total(from_any(stream)) == 10      # the documented copying route


def test_empty_stream_reads_as_an_empty_array():
    empty = pa.table({"x": pa.chunked_array([], type=pa.int64())})
    producer = StreamProducer(empty)

    assert total(producer) == 0
    assert from_any(producer).equals(pa.array([], pa.int64()))


def test_record_batch_stream_reads_column_zero():
    table = pa.table({"x": pa.array([1, None, 3]), "y": pa.array(list("abc"))})
    assert total(StreamProducer(table)) == 4


def test_stream_errors_surface_as_value_error():
    batches = pa.table({"x": pa.array([1, 2, 3])}).to_batches()

    def failing(after):
        def generate():
            for batch in batches[:after]:
                yield batch
            raise RuntimeError("boom")
        return pa.RecordBatchReader.from_batches(batches[0].schema, generate())

    for after in (0, 1):
        slot, release = _array_slot()
        with pytest.raises(ValueError, match="boom"):
            take_array_into(StreamProducer(failing(after)),
                            ctypes.addressof(slot), pa.int64())
        release()


def test_stream_failure_without_a_message():
    """A stream whose callbacks fail but report no message."""
    release_cb_type = ctypes.CFUNCTYPE(None, ctypes.POINTER(ArrowArrayStream))
    get_schema_type = ctypes.CFUNCTYPE(
        ctypes.c_int, ctypes.POINTER(ArrowArrayStream),
        ctypes.POINTER(ArrowSchema))
    get_next_type = ctypes.CFUNCTYPE(
        ctypes.c_int, ctypes.POINTER(ArrowArrayStream),
        ctypes.POINTER(ArrowArray))
    get_error_type = ctypes.CFUNCTYPE(
        ctypes.c_char_p, ctypes.POINTER(ArrowArrayStream))
    new_capsule = ctypes.PYFUNCTYPE(
        ctypes.py_object, ctypes.c_void_p, ctypes.c_char_p,
        ctypes.c_void_p)(("PyCapsule_New", ctypes.pythonapi))

    class SilentFailure:
        """Every callback fails and ``get_last_error`` returns nothing."""

        def __init__(self):
            self._callbacks = [
                get_schema_type(lambda stream, schema: 5),
                get_next_type(lambda stream, array: 5),
                get_error_type(lambda stream: None),
                release_cb_type(lambda stream: None),
            ]
            self._streams = []

        def __arrow_c_stream__(self, requested_schema=None):
            # a fresh struct per call: the capsule takes ownership of the one
            # it wraps, so reusing it would hand out a freed pointer
            stream = ArrowArrayStream()
            for name, callback in zip(
                    ("get_schema", "get_next", "get_last_error", "release"),
                    self._callbacks):
                setattr(stream, name, ctypes.cast(callback, ctypes.c_void_p))
            self._streams.append(stream)      # the callbacks must outlive it
            return new_capsule(ctypes.addressof(stream),
                               b"arrow_array_stream", None)

    producer = SilentFailure()
    with pytest.raises(ValueError, match="Arrow stream failed"):
        dtype_of(producer)

    slot, release = _array_slot()
    with pytest.raises(ValueError, match="Arrow stream failed"):
        take_array_into(producer, ctypes.addressof(slot), pa.int64())
    release()


def test_misnamed_capsule_is_a_type_error():
    class Swapped:
        def __arrow_c_array__(self, requested_schema=None):
            schema, array = pa.array([1]).__arrow_c_array__()
            return array, schema          # swapped on purpose

    slot, release = _array_slot()
    with pytest.raises(TypeError,
                       match="expected a PyCapsule named 'arrow_array'"):
        take_array_into(Swapped(), ctypes.addressof(slot), pa.int64())
    release()


def test_no_protocol_is_a_type_error():
    slot, release = _array_slot()
    for call in (lambda: take_array_into(object(), ctypes.addressof(slot),
                                         pa.int64()),
                 lambda: dtype_of(object()),
                 lambda: from_any(object())):
        with pytest.raises(TypeError, match="implements neither"):
            call()
    release()


def test_protocol_found_on_the_instance():
    class Delegating:
        """No class-level protocol: a per-instance wrapper answers instead."""

        def __init__(self, array):
            self._array = array

        def __getattr__(self, name):
            return getattr(self._array, name)

    producer = Delegating(pa.array([1, 2, 3]))
    assert _protocol_of(producer) == "__arrow_c_array__"
    assert isinstance(producer, Delegating)
    register_producer(Delegating)
    assert total(producer) == 6


def test_dtype_cache_skips_unhashable_hints():
    class Unhashable:
        dtype = ["int", "64"]

        def __arrow_c_array__(self, requested_schema=None):
            return pa.array([1], type=pa.int64()).__arrow_c_array__(
                requested_schema)

    before = len(_DTYPE_CACHE)
    assert dtype_of(Unhashable()) == pa.int64()
    assert len(_DTYPE_CACHE) == before


def test_dtype_cache_is_bounded():
    class Hinted:
        dtype = None

        def __init__(self, hint):
            self.dtype = hint

        def __arrow_c_array__(self, requested_schema=None):
            return pa.array([1], type=pa.int64()).__arrow_c_array__(
                requested_schema)

    for k in range(_DTYPE_CACHE_LIMIT + 44):
        dtype_of(Hinted(f"int64-{k}"))
    assert len(_DTYPE_CACHE) <= _DTYPE_CACHE_LIMIT


def test_producer_buffers_are_not_kept_alive_by_the_call():
    seen = []

    class Producer(ArrayProducer):
        def __arrow_c_array__(self, requested_schema=None):
            seen.append(weakref.ref(self._array))
            return super().__arrow_c_array__(requested_schema)

    register_producer(Producer)
    array = pa.array([1, 2, 3])
    assert total(Producer(array)) == 6

    del array
    gc.collect()
    assert seen[0]() is None        # nothing from the call is kept alive


def test_capsule_struct_matches_the_c_layout():
    assert ctypes.sizeof(ArrowArray) == 80
    assert [name for name, _ in ArrowArray._fields_] == [
        "length", "null_count", "offset", "n_buffers", "n_children",
        "buffers", "children", "dictionary", "release", "private_data",
    ]
    assert ctypes.sizeof(ArrowArrayStream) == 40
    assert [name for name, _ in ArrowArrayStream._fields_] == [
        "get_schema", "get_next", "get_last_error", "release", "private_data",
    ]
    assert [name for name, _ in ArrowSchema._fields_] == [
        "format", "name", "metadata", "flags", "n_children", "children",
        "dictionary", "release", "private_data",
    ]


def test_typing_a_stream_producer_is_cached():
    """Numba re-types per call: the schema must not be read every time."""
    opened = []

    class Producer(StreamProducer):
        dtype = "int64"          # cheap, hashable, stands in for the schema

        def __arrow_c_stream__(self, requested_schema=None):
            opened.append(1)
            return super().__arrow_c_stream__(requested_schema)

    register_producer(Producer)
    producer = Producer(pa.chunked_array([[1, 2, 3]]))
    assert total(producer) == 6          # one stream for typing, one for data

    before = len(opened)
    assert total(producer) == 6
    assert len(opened) - before == 1     # typing came from the cache


def test_stream_typing_cache_also_skips_the_schema():
    """``from_stream`` is what reads a schema, so count the capsules."""
    opened = []

    class Producer(StreamProducer):
        def __arrow_c_stream__(self, requested_schema=None):
            opened.append(1)
            return super().__arrow_c_stream__(requested_schema)

    producer = Producer(pa.chunked_array([[1, 2, 3]]))
    assert from_stream(producer.__arrow_c_stream__(), pa.int64()).length == 3
    assert len(opened) == 1


def test_producer_with_too_few_buffers_is_refused():
    """A struct with fewer buffers than its type needs must raise, not read
    past the end of the buffer array."""
    class Liar:
        """Says "string", exports an int64 struct (two buffers, not three)."""

        def __arrow_c_array__(self):
            schema, _ = pa.array(["a"]).__arrow_c_array__()
            _, array = pa.array([1, 2]).__arrow_c_array__()
            return schema, array

    slot, release = _array_slot()
    with pytest.raises(ValueError, match="needs 3"):
        take_array_into(Liar(), ctypes.addressof(slot), pa.string())
    release()

    # the refused struct is released, so repeated refusals do not leak
    pool = pa.default_memory_pool()
    big = pa.array(np.arange(100_000)).cast(pa.int32())
    take_array_into(ArrayProducer(big), ctypes.addressof(slot), pa.int32())
    release_struct(slot)

    before = pool.bytes_allocated()
    for _ in range(50):
        slot, release = _array_slot()
        with pytest.raises(ValueError, match="needs 3"):
            take_array_into(Liar(), ctypes.addressof(slot), pa.string())
        release()
    gc.collect()
    assert pool.bytes_allocated() - before < 1 << 20


def test_unknown_null_count_without_a_bitmap_means_no_nulls():
    """The C data interface allows ``null_count == -1`` ("not computed") with
    no validity buffer: the array then has no nulls at all.

    pyarrow always exports a computed count, so the struct is patched to look
    like a producer that does not compute it.
    """
    class UnknownCount:
        def __arrow_c_array__(self, requested_schema=None):
            schema, array = pa.array(np.arange(200)).__arrow_c_array__()
            struct = ArrowArray.from_address(
                capsule_pointer(array, b"arrow_array"))
            assert not struct.buffers[0]      # dense: no validity buffer
            struct.null_count = -1
            return schema, array

    register_producer(UnknownCount)
    assert valid_flags(UnknownCount()).all()
    assert sum_and_nulls(UnknownCount()) == (sum(range(200)), 0)


def test_object_dtype_columns_do_not_share_a_cached_type():
    """Two pandas object columns can hold a string and a struct: the dtype
    cache must not answer the second with the first one's type."""
    pandas = pytest.importorskip("pandas")

    _DTYPE_CACHE.clear()
    words = pandas.Series([{"x": "a"}, {"x": "b"}], dtype=object)
    numbers = pandas.Series([{"x": 1}, {"x": 2}], dtype=object)

    assert dtype_of(words) == pa.string()
    assert dtype_of(numbers) == pa.int64()
