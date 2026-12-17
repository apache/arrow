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

# cython: language_level = 3
# distutils: language = c++

from cython.operator cimport dereference as deref

from pyarrow.includes.common cimport *
from pyarrow.includes.libarrow cimport CArray, CDataType, CField, CMemoryPool, CRecordBatch
from pyarrow.includes.libarrow_testing cimport (
    CRandomArrayGenerator, CSeedType, kDefaultBufferAlignment
)
from pyarrow.lib cimport (
    _Weakrefable, Field, MemoryPool, Schema, Table,
    ensure_type, maybe_unbox_memory_pool,
    pyarrow_unwrap_data_type, pyarrow_unwrap_field,
    pyarrow_wrap_array, pyarrow_wrap_batch
)


cdef CSeedType _validate_seed(object seed) except ? 0:
    if isinstance(seed, bool) or not isinstance(seed, int):
        raise TypeError(f"seed must be an int, got {type(seed).__name__}")
    if seed < -2**31 or seed > 2**31 - 1:
        raise OverflowError(
            f"seed must be in [-2147483648, 2147483647], got {seed}")
    return <CSeedType>seed


cdef class RandomArrayGenerator(_Weakrefable):
    """
    Generator for random Arrow arrays, record batches, and tables.

    Parameters
    ----------
    seed : int, default 0
        Random seed used to initialize the generator (32-bit signed integer).
    """
    cdef:
        unique_ptr[CRandomArrayGenerator] generator

    def __cinit__(self, seed=0):
        cdef CSeedType c_seed = _validate_seed(seed)
        self.generator.reset(new CRandomArrayGenerator(c_seed))

    def array_of(self, type_or_field, int64_t size, *,
                 null_probability=None, MemoryPool memory_pool=None):
        """
        Generate a random Array of the specified DataType or Field.

        Parameters
        ----------
        type_or_field : DataType or Field
            The Arrow type or field describing the array to generate.
            When a Field is passed, generation options can be configured via
            field metadata (e.g., ``min``, ``max``, ``null_probability``,
            ``nan_probability``, ``true_probability``, ``min_length``,
            ``max_length``, ``unique``).
        size : int
            The number of elements in the generated array.
        null_probability : float, optional
            Probability of a slot being null when ``type_or_field`` is a
            DataType. Cannot be specified when passing a Field.
        memory_pool : MemoryPool, optional
            Memory pool to allocate buffers from.

        Returns
        -------
        Array
            A randomly generated Arrow array.
        """
        cdef:
            CMemoryPool* pool = maybe_unbox_memory_pool(memory_pool)
            shared_ptr[CField] c_field
            shared_ptr[CDataType] c_type
            double c_null_prob
            shared_ptr[CArray] c_arr

        if size < 0:
            raise ValueError(f"size must be non-negative, got {size}")

        if isinstance(type_or_field, Field):
            if null_probability is not None:
                raise ValueError(
                    "null_probability cannot be passed when type_or_field "
                    "is a Field; set 'null_probability' in field metadata "
                    "instead")
            c_field = pyarrow_unwrap_field(type_or_field)
            with nogil:
                c_arr = self.generator.get().ArrayOf(
                    deref(c_field), size, kDefaultBufferAlignment, pool)
            return pyarrow_wrap_array(c_arr)

        c_type = pyarrow_unwrap_data_type(
            ensure_type(type_or_field, allow_none=False))
        if null_probability is None:
            c_null_prob = 0.0
        elif isinstance(null_probability, bool):
            raise TypeError(
                f"null_probability must be a float, got {type(null_probability).__name__}")
        else:
            c_null_prob = float(null_probability)
        if not (0.0 <= c_null_prob <= 1.0):
            raise ValueError(
                f"null_probability must be in [0, 1], got {null_probability}")
        with nogil:
            c_arr = self.generator.get().ArrayOf(
                c_type, size, c_null_prob, kDefaultBufferAlignment, pool)
        return pyarrow_wrap_array(c_arr)

    def batch_of(self, schema_or_fields, int64_t size, *,
                 MemoryPool memory_pool=None):
        """
        Generate a random RecordBatch of the specified Schema or fields.

        Parameters
        ----------
        schema_or_fields : Schema or iterable of Field
            Schema or fields describing the columns to generate.
        size : int
            The number of rows in the generated RecordBatch.
        memory_pool : MemoryPool, optional
            Memory pool to allocate buffers from.

        Returns
        -------
        RecordBatch
            A randomly generated Arrow record batch.
        """
        cdef:
            CMemoryPool* pool = maybe_unbox_memory_pool(memory_pool)
            vector[shared_ptr[CField]] c_fields
            shared_ptr[CRecordBatch] c_batch

        if size < 0:
            raise ValueError(f"size must be non-negative, got {size}")

        for item in schema_or_fields:
            if not isinstance(item, Field):
                raise TypeError(
                    f"Expected Field instances, got {type(item).__name__}")
            c_fields.push_back(pyarrow_unwrap_field(item))

        with nogil:
            c_batch = self.generator.get().BatchOf(
                c_fields, size, kDefaultBufferAlignment, pool)
        batch = pyarrow_wrap_batch(c_batch)
        if isinstance(schema_or_fields, Schema) and schema_or_fields.metadata:
            batch = batch.replace_schema_metadata(schema_or_fields.metadata)
        return batch

    def table_of(self, schema_or_fields, int64_t size, *,
                 MemoryPool memory_pool=None):
        """
        Generate a random Table of the specified Schema or fields.

        Parameters
        ----------
        schema_or_fields : Schema or iterable of Field
            Schema or fields describing the columns to generate.
        size : int
            The number of rows in the generated Table.
        memory_pool : MemoryPool, optional
            Memory pool to allocate buffers from.

        Returns
        -------
        Table
            A randomly generated Arrow table.
        """
        batch = self.batch_of(schema_or_fields, size, memory_pool=memory_pool)
        return Table.from_batches([batch], schema=batch.schema)
