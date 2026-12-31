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

#include "parquet/delta_bit_pack_simd_internal.h"

#include <array>

#include "arrow/util/dispatch_internal.h"

namespace parquet::internal {

namespace {

using ::arrow::internal::DynamicDispatch;

struct ReconstructDeltaInt32DynamicFunction {
  using FunctionType = uint32_t (*)(int32_t*, int, uint32_t, uint32_t);

  static constexpr auto targets() {
    return std::array{
        ARROW_DISPATCH_TARGET_NONE(&ReconstructDeltaValuesScalar<int32_t>)  //
        ARROW_DISPATCH_TARGET_NEON(&ReconstructDeltaValuesInt32Neon)        //
        ARROW_DISPATCH_TARGET_SSE4_2(&ReconstructDeltaValuesInt32Sse42)     //
        ARROW_DISPATCH_TARGET_AVX2(&ReconstructDeltaValuesInt32Avx2)        //
    };
  }
};

struct ReconstructDeltaInt64DynamicFunction {
  using FunctionType = uint64_t (*)(int64_t*, int, uint64_t, uint64_t);

  static constexpr auto targets() {
    return std::array{
        ARROW_DISPATCH_TARGET_NONE(&ReconstructDeltaValuesScalar<int64_t>)  //
        // 128-bit registers hold only two int64 lanes, where the SIMD scan is slower
        // than scalar additions; vectorize int64 starting at 256-bit AVX2 (4 lanes).
        ARROW_DISPATCH_TARGET_AVX2(&ReconstructDeltaValuesInt64Avx2)  //
    };
  }
};

}  // namespace

uint32_t ReconstructDeltaValues(int32_t* values, int num_values, uint32_t min_delta,
                                uint32_t previous_value) {
  static DynamicDispatch<ReconstructDeltaInt32DynamicFunction> dispatch;
  return dispatch(values, num_values, min_delta, previous_value);
}

uint64_t ReconstructDeltaValues(int64_t* values, int num_values, uint64_t min_delta,
                                uint64_t previous_value) {
  static DynamicDispatch<ReconstructDeltaInt64DynamicFunction> dispatch;
  return dispatch(values, num_values, min_delta, previous_value);
}

}  // namespace parquet::internal
