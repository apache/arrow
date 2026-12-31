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

#if defined(ARROW_HAVE_NEON)
#  define RECONSTRUCT_DELTA_PLATFORM ReconstructDeltaValuesInt32Neon
#  if defined(__aarch64__) || defined(_M_ARM64)
#    define ARCH_PLATFORM xsimd::neon64
#  endif
#elif defined(ARROW_HAVE_SSE4_2) || defined(ARROW_HAVE_RUNTIME_SSE4_2)
#  define RECONSTRUCT_DELTA_PLATFORM ReconstructDeltaValuesInt32Sse42
#  define ARCH_PLATFORM xsimd::sse4_2
#endif

#if defined(RECONSTRUCT_DELTA_PLATFORM)

#  include "parquet/delta_bit_pack_simd_internal.h"
#  if defined(ARCH_PLATFORM)
#    include "parquet/delta_bit_pack_simd_kernel_internal.h"
#  endif

namespace parquet::internal {

uint32_t RECONSTRUCT_DELTA_PLATFORM(int32_t* values, int num_values, uint32_t min_delta,
                                    uint32_t previous_value) {
#  if defined(ARCH_PLATFORM)
  return ReconstructDeltaValuesSimd<ARCH_PLATFORM>(values, num_values, min_delta,
                                                   previous_value);
#  else
  return ReconstructDeltaValuesScalar(values, num_values, min_delta, previous_value);
#  endif
}

}  // namespace parquet::internal

#  undef ARCH_PLATFORM
#  undef RECONSTRUCT_DELTA_PLATFORM
#endif  // RECONSTRUCT_DELTA_PLATFORM
