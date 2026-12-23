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

// Fast boundary for a pa.Array: fills *out* with the array's metadata and
// *buffers* with its buffer addresses (a shared zero word where Arrow has
// none), and leaves ``release`` null. The buffers belong to *obj*, which the
// caller must keep alive for as long as the struct is read; nothing here may
// escape the call. Returns 1 when filled, 0 for a value on the generic
// producer path, -1 on a Python error.
ARROW_PYTHON_EXPORT
int32_t PyArrow_BorrowArray(PyObject* obj, int32_t n_buffers, ArrowArray* out,
                            const void** buffers);

}  // extern "C"
