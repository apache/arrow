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

#include <compare>
#include <cstdint>
#include <limits>
#include <type_traits>

#include "arrow/util/float16.h"
#include "arrow/util/ubsan.h"

namespace parquet::internal {

template <typename Int, typename T>
inline std::strong_ordering TotalOrderCompareBits(T lhs, T rhs) {
  // https://parquet.apache.org/blog/2026/05/29/taming-floating-point-statistics-in-apache-parquet-ieee-754-total-order-and-nan-counts/
  auto lhs_bits = ::arrow::util::SafeCopy<Int>(lhs);
  auto rhs_bits = ::arrow::util::SafeCopy<Int>(rhs);
  using UInt = std::make_unsigned_t<Int>;
  constexpr int sign_shift = sizeof(Int) * 8 - 1;
  lhs_bits ^= static_cast<Int>(static_cast<UInt>(lhs_bits >> sign_shift) >> 1);
  rhs_bits ^= static_cast<Int>(static_cast<UInt>(rhs_bits >> sign_shift) >> 1);
  return lhs_bits <=> rhs_bits;
}

// TODO: Use std::strong_order once all supported standard libraries implement its
// floating-point overloads.
inline std::strong_ordering TotalOrderCompare(float lhs, float rhs) {
  static_assert(std::numeric_limits<float>::is_iec559);
  return TotalOrderCompareBits<int32_t>(lhs, rhs);
}

inline std::strong_ordering TotalOrderCompare(double lhs, double rhs) {
  static_assert(std::numeric_limits<double>::is_iec559);
  return TotalOrderCompareBits<int64_t>(lhs, rhs);
}

inline std::strong_ordering TotalOrderCompare(::arrow::util::Float16 lhs,
                                              ::arrow::util::Float16 rhs) {
  return TotalOrderCompareBits<int16_t>(lhs.bits(), rhs.bits());
}

}  // namespace parquet::internal
