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

"""Arrow PyCapsule producers: typing, zero-copy import and buffer ownership."""

import ctypes
import gc
import mmap
import sys
import weakref

import pytest

import pyarrow as pa

nb = pytest.importorskip("numba")
import numpy as np  # noqa: E402  (numba requires numpy)

from pyarrow.numba import _register, from_any, register_producer  # noqa: E402
from pyarrow.numba._capsule import (  # noqa: E402
    _DTYPE_CACHE,
    _DTYPE_CACHE_LIMIT,
    _protocol_of,
    dtype_of,
    take_array_into,
)
from pyarrow.tests.numba_util import (  # noqa: E402
    ArrayProducer,
    StreamProducer,
    pandas_series,
    sum_and_nulls,
    total,
    valid_flags,
)

_register()


def test_accepts_a_non_pyarrow_capsule_producer():
    array = pa.array([1, None, 3, 4])
    assert total(ArrayProducer(array)) == 8
    assert from_any(array) is array
    with pytest.raises(TypeError, match="implements neither"):
        from_any(object())


def test_capsule_producer_is_zero_copy():
    array = pa.array([2, 3, None, 5])
    imported = from_any(ArrayProducer(array))
    assert imported.buffers()[1].address == array.buffers()[1].address


def test_stream_errors_surface_as_value_error():
    batches = pa.table({"x": pa.array([1, 2, 3])}).to_batches()

    def failing(after):
        def generate():
            for batch in batches[:after]:
                yield batch
            raise RuntimeError("boom")
        return pa.RecordBatchReader.from_batches(batches[0].schema, generate())

    for after in (0, 1):
        with pytest.raises(ValueError, match="boom"):
            from_any(StreamProducer(failing(after)))


def test_misnamed_capsule_is_refused():
    class Swapped:
        def __arrow_c_array__(self, requested_schema=None):
            schema, array = pa.array([1]).__arrow_c_array__()
            return array, schema          # swapped on purpose

    with pytest.raises(ValueError, match="incorrect name"):
        from_any(Swapped())


def test_no_protocol_is_a_type_error():
    for call in (lambda: take_array_into(object(), 0, pa.int64()),
                 lambda: dtype_of(object()),
                 lambda: from_any(object())):
        with pytest.raises(TypeError, match="implements neither"):
            call()


def test_producer_with_too_few_buffers_is_refused():
    """A struct with fewer buffers than its type needs must raise, not read
    past the end of the buffer array, and must not leak."""
    class Liar:
        """Says "string", exports an int64 struct (two buffers, not three)."""

        def __arrow_c_array__(self, requested_schema=None):
            schema, _ = pa.array(["a"]).__arrow_c_array__()
            _, array = ArrayProducer(big).__arrow_c_array__()
            return schema, array

    pool = pa.default_memory_pool()
    big = pa.array(np.arange(100_000)).cast(pa.int32())
    before = pool.bytes_allocated()
    for _ in range(50):
        with pytest.raises(ValueError, match="Expected 3 buffers"):
            from_any(Liar())
    gc.collect()
    assert pool.bytes_allocated() - before < 1 << 20


def test_producer_whose_type_changed_since_typing_is_refused():
    """The dtype cache keys on a hint: a producer exporting another type than
    the compiled code was typed for must raise, not be read as that type."""
    class Hinted(ArrayProducer):
        dtype = "same hint for both"

    register_producer(Hinted)
    assert total(Hinted(pa.array([1, 2]))) == 3
    with pytest.raises(TypeError, match="typed for int64"):
        total(Hinted(pa.array(["a", "b"])))


def test_unknown_null_count_without_a_bitmap_means_no_nulls():
    """The C data interface allows ``null_count == -1`` ("not computed") with
    no validity buffer: the array then has no nulls at all.

    pyarrow always exports a computed count, so the struct is patched to look
    like a producer that does not compute it.
    """
    get_pointer = ctypes.pythonapi.PyCapsule_GetPointer
    get_pointer.argtypes = [ctypes.py_object, ctypes.c_char_p]
    get_pointer.restype = ctypes.c_void_p

    class UnknownCount:
        def __arrow_c_array__(self, requested_schema=None):
            schema, array = pa.array(np.arange(200)).__arrow_c_array__()
            struct = get_pointer(array, b"arrow_array")
            buffers = ctypes.c_void_p.from_address(struct + 40).value
            assert not ctypes.c_void_p.from_address(buffers).value  # dense
            ctypes.c_int64.from_address(struct + 8).value = -1      # null_count
            return schema, array

    register_producer(UnknownCount)
    assert valid_flags(UnknownCount()).all()
    assert sum_and_nulls(UnknownCount()) == (sum(range(200)), 0)


@pytest.mark.skipif(sys.platform == "win32", reason="needs mprotect")
def test_bitmap_ending_at_unmapped_memory_is_read_bytewise():
    """A producer's bitmap need not be padded: its last byte can sit right
    before an unmapped page, so the null test must not load past it."""
    page = mmap.PAGESIZE
    region = mmap.mmap(-1, 2 * page)
    region[page - 1] = 0b10110111
    base = ctypes.addressof(ctypes.c_char.from_buffer(region))
    libc = ctypes.CDLL(None, use_errno=True)
    libc.mprotect.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int]
    assert libc.mprotect(base + page, page, 0) == 0     # PROT_NONE

    bitmap = pa.foreign_buffer(base + page - 1, 1, base=region)
    values = pa.array(np.arange(8)).buffers()[1]
    array = pa.Array.from_buffers(pa.int64(), 8, [bitmap, values], null_count=2)
    assert array.buffers()[0].address == base + page - 1
    assert valid_flags(array).tolist() == [True, True, True, False,
                                           True, True, False, True]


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


def test_object_dtype_columns_do_not_share_a_cached_type():
    """Two pandas object columns can hold a string and a struct: the dtype
    cache must not answer the second with the first one's type."""
    _DTYPE_CACHE.clear()
    words = pandas_series([{"x": "a"}, {"x": "b"}], dtype=object)
    numbers = pandas_series([{"x": 1}, {"x": 2}], dtype=object)

    assert dtype_of(words) == pa.string()
    assert dtype_of(numbers) == pa.int64()
