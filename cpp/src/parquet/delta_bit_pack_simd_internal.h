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
#include <type_traits>

#include "parquet/platform.h"

namespace parquet::internal {

// Reconstructs delta-encoded values in place using unsigned arithmetic so
// overflow wraps as required by the Parquet DELTA_BINARY_PACKED specification.
template <typename T>
std::make_unsigned_t<T> ReconstructDeltaValuesScalar(
    T* values, int num_values, std::make_unsigned_t<T> min_delta,
    std::make_unsigned_t<T> previous_value) {
  using UT = std::make_unsigned_t<T>;
  for (int i = 0; i < num_values; ++i) {
    previous_value += min_delta + static_cast<UT>(values[i]);
    values[i] = static_cast<T>(previous_value);
  }
  return previous_value;
}

// Dispatches to the widest available SIMD prefix-sum kernel for this CPU.
PARQUET_EXPORT uint32_t ReconstructDeltaValues(int32_t* values, int num_values,
                                               uint32_t min_delta,
                                               uint32_t previous_value);
PARQUET_EXPORT uint64_t ReconstructDeltaValues(int64_t* values, int num_values,
                                               uint64_t min_delta,
                                               uint64_t previous_value);

#if defined(ARROW_HAVE_NEON)
uint32_t ReconstructDeltaValuesInt32Neon(int32_t* values, int num_values,
                                         uint32_t min_delta, uint32_t previous_value);
#endif

#if defined(ARROW_HAVE_SSE4_2) || defined(ARROW_HAVE_RUNTIME_SSE4_2)
uint32_t ReconstructDeltaValuesInt32Sse42(int32_t* values, int num_values,
                                          uint32_t min_delta, uint32_t previous_value);
#endif

#if defined(ARROW_HAVE_AVX2) || defined(ARROW_HAVE_RUNTIME_AVX2)
uint32_t ReconstructDeltaValuesInt32Avx2(int32_t* values, int num_values,
                                         uint32_t min_delta, uint32_t previous_value);
uint64_t ReconstructDeltaValuesInt64Avx2(int64_t* values, int num_values,
                                         uint64_t min_delta, uint64_t previous_value);
#endif

}  // namespace parquet::internal
