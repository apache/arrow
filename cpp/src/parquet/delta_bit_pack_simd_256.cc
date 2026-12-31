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

#if !defined(ARROW_HAVE_AVX2) && !defined(ARROW_HAVE_RUNTIME_AVX2)
#  error "This file must be compiled with AVX2 enabled"
#endif

#include "parquet/delta_bit_pack_simd_internal.h"
#include "parquet/delta_bit_pack_simd_kernel_internal.h"

namespace parquet::internal {

uint32_t ReconstructDeltaValuesInt32Avx2(int32_t* values, int num_values,
                                         uint32_t min_delta, uint32_t previous_value) {
  return ReconstructDeltaValuesSimd<xsimd::avx2>(values, num_values, min_delta,
                                                 previous_value);
}

uint64_t ReconstructDeltaValuesInt64Avx2(int64_t* values, int num_values,
                                         uint64_t min_delta, uint64_t previous_value) {
  return ReconstructDeltaValuesSimd<xsimd::avx2>(values, num_values, min_delta,
                                                 previous_value);
}

}  // namespace parquet::internal
