// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#pragma once

#include <cstdint>

#include "arrow/c/abi.h"
#include "arrow/python/platform.h"
#include "arrow/python/visibility.h"

extern "C" {

// A growable buffer from the Arrow memory pool. Compiled code reads data and
// capacity directly; every call below keeps them in step with the buffer.
struct PyArrow_PoolBuffer {
  uint8_t* data;
  int64_t capacity;  // in bytes
  void* buffer;      // the arrow::ResizableBuffer, owned
};
using PyArrow_PoolBufferPtr = PyArrow_PoolBuffer*;

// On error these set a Python exception and report it: a null pointer from
// PyArrow_AllocatePoolBuffer, a negative status from the others. The
// exceptions go through the C API that importing pyarrow.lib initializes.
ARROW_PYTHON_EXPORT
PyArrow_PoolBufferPtr PyArrow_AllocatePoolBuffer(int64_t size);

// Reserve additional capacity for the pool buffer. Returns 0 on success, negative on
// error.
ARROW_PYTHON_EXPORT
int32_t PyArrow_PoolBufferReserve(PyArrow_PoolBufferPtr buf, int64_t capacity);

// Resize the pool buffer to exactly the given size. Returns 0 on success, negative on
// error.
ARROW_PYTHON_EXPORT
int32_t PyArrow_PoolBufferResizeExactly(PyArrow_PoolBufferPtr buf, int64_t size);

// Destroy the pool buffer, releasing its memory.
ARROW_PYTHON_EXPORT
void PyArrow_PoolBufferDestroy(PyArrow_PoolBufferPtr buf);

// Takes the buffers in every case, error or not. Validates the array against
// its type and length (buffer sizes, not each value) before exporting it.
ARROW_PYTHON_EXPORT
int32_t PyArrow_MakeAndExportArray(int32_t type_id, int64_t length, int64_t null_count,
                                   int32_t num_buffers, PyArrow_PoolBufferPtr* buffers,
                                   ArrowArray* out);

// Release the exported array, freeing its resources.
ARROW_PYTHON_EXPORT
void PyArrow_ReleaseArray(ArrowArray* array);

}  // extern "C"
