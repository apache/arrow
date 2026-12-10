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

#include "arrow/python/numba.h"

#include "arrow/array/data.h"
#include "arrow/array/util.h"
#include "arrow/array/validate.h"
#include "arrow/buffer.h"
#include "arrow/c/bridge.h"
#include "arrow/c/helpers.h"
#include "arrow/status.h"
#include "arrow/type.h"
#include "arrow/util/macros.h"

#include "arrow/python/common.h"
#include "arrow/python/pyarrow.h"

namespace {

using arrow::ResizableBuffer;

ResizableBuffer* Get(PyArrow_PoolBufferPtr pool) {
  return static_cast<ResizableBuffer*>(pool->buffer);
}

// Take the buffer out of *pool* and free the wrapper.
std::shared_ptr<arrow::Buffer> Take(PyArrow_PoolBufferPtr pool) {
  std::shared_ptr<arrow::Buffer> buffer(Get(pool));
  delete pool;
  return buffer;
}

int32_t Sync(PyArrow_PoolBufferPtr pool, const arrow::Status& status) {
  int32_t code = arrow::py::internal::check_status(status);
  if (code >= 0) {
    pool->data = Get(pool)->mutable_data();
    pool->capacity = Get(pool)->capacity();
  }
  return code;
}

}  // namespace

PyArrow_PoolBufferPtr PyArrow_AllocatePoolBuffer(int64_t size) {
  using namespace arrow;
  // Will raise an exception and returning a null unique_ptr on error
  auto buffer = py::GetResultValue(AllocateResizableBuffer(size));
  if (!buffer) return nullptr;
  auto pool = new PyArrow_PoolBuffer{nullptr, 0, buffer.release()};
  Sync(pool, Status::OK());
  return pool;
}

int32_t PyArrow_PoolBufferReserve(PyArrow_PoolBufferPtr pool, int64_t capacity) {
  return Sync(pool, Get(pool)->Reserve(capacity));
}

int32_t PyArrow_PoolBufferResizeExactly(PyArrow_PoolBufferPtr pool, int64_t size) {
  return Sync(pool, Get(pool)->Resize(size, /*shrink_to_fit=*/true));
}

void PyArrow_PoolBufferDestroy(PyArrow_PoolBufferPtr pool) { Take(pool); }

int32_t PyArrow_MakeAndExportArray(int32_t type_id, int64_t length, int64_t null_count,
                                   int32_t num_buffers,
                                   PyArrow_PoolBufferPtr* buffer_ptrs, ArrowArray* out) {
  using namespace arrow;
  // owned from here: on any error below they are freed with the vector
  BufferVector buffers(num_buffers);
  for (int32_t i = 0; i < num_buffers; ++i) {
    buffers[i] = Take(buffer_ptrs[i]);
  }
  return py::internal::check_status([&]() -> Status {
    ARROW_ASSIGN_OR_RAISE(auto type, type_singleton(static_cast<Type::type>(type_id)));
    auto data = ArrayData::Make(std::move(type), length, std::move(buffers), null_count);
    RETURN_NOT_OK(internal::ValidateArray(*data));
    return ExportArray(std::move(data), out);
  }());
}

void PyArrow_ReleaseArray(ArrowArray* array) { ArrowArrayRelease(array); }
