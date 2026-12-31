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

#include <cstddef>
#include <cstdint>
#include <type_traits>

#include <xsimd/xsimd.hpp>

#include "arrow/util/endian.h"
#include "parquet/delta_bit_pack_simd_internal.h"

namespace parquet::internal {

// Applies log2(Batch::size) inclusive-scan steps using lane-shifting additions.
template <std::size_t kShift, typename Batch>
inline Batch InclusiveScan(Batch values) {
  if constexpr (kShift < Batch::size) {
    values += xsimd::slide_left<kShift * sizeof(typename Batch::value_type)>(values);
    return InclusiveScan<kShift * 2>(values);
  } else {
    return values;
  }
}

// Vectorized in-place prefix sum: values[i] = previous_value + sum_{k<=i}(min_delta +
// values[k]). Requires little-endian lane order for slide_left and >= 4 lanes per
// register (at 2 lanes the scan latency exceeds scalar dependent additions).
template <typename Arch, typename T>
inline std::make_unsigned_t<T> ReconstructDeltaValuesSimd(
    T* values, int num_values, std::make_unsigned_t<T> min_delta,
    std::make_unsigned_t<T> previous_value) {
  using UT = std::make_unsigned_t<T>;
  using Batch = xsimd::batch<UT, Arch>;
  constexpr int kLanes = static_cast<int>(Batch::size);
  int i = 0;

#if ARROW_LITTLE_ENDIAN
  if constexpr (kLanes >= 4) {
    struct LastLane {
      static constexpr unsigned get(unsigned /*index*/, unsigned size) {
        return size - 1;
      }
    };
    const auto last_lane = xsimd::make_batch_constant<UT, LastLane, Arch>();
    const Batch min_delta_batch(min_delta);
    Batch carry(previous_value);
    for (; i + kLanes <= num_values; i += kLanes) {
      // Adding min_delta before the scan lets the scan accumulate its running multiple
      // instead of multiplying by lane index.
      Batch batch =
          xsimd::bitwise_cast<UT>(xsimd::batch<T, Arch>::load_unaligned(values + i));
      batch = InclusiveScan<1>(batch + min_delta_batch) + carry;
      xsimd::bitwise_cast<T>(batch).store_unaligned(values + i);
      carry = xsimd::swizzle(batch, last_lane);
    }
    previous_value = carry.get(0);
  }
#endif

  return ReconstructDeltaValuesScalar(values + i, num_values - i, min_delta,
                                      previous_value);
}

}  // namespace parquet::internal
