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

// The PFOR encoder's per-vector choices: values or differences, the frame of
// reference and the bit width. A plan costs its packed bits plus ExceptionBits()
// per exception; pfor.cc writes the bytes.

#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <cstring>
#include <limits>

#include "arrow/util/pfor/pfor_constants_internal.h"

namespace arrow::util::pfor {

/// \brief A bit width and the number of exceptions it leaves.
struct BitWidthResult {
  uint8_t bit_width = 0;
  PforConstants::ExceptionCountType num_exceptions = 0;
};

/// \brief Bits an exception costs: its position plus a full-width value.
template <typename T>
constexpr int64_t ExceptionBits() {
  return static_cast<int64_t>(sizeof(PforConstants::PositionType)) * 8 +
         static_cast<int64_t>(sizeof(T)) * 8;
}

/// \brief out[b] counts the values whose residual from `frame` needs exactly b
/// bits. The subtraction wraps, so a value below the frame lands in a wide bin.
template <typename T>
void BuildResidualHistogram(const T* values, int32_t num_elements, T frame,
                            std::array<int32_t, 65>* out) {
  using UnsignedT = typename PforTypeTraits<T>::UnsignedType;
  const auto unsigned_frame = static_cast<UnsignedT>(frame);

  // Four accumulators, so that repeated bins do not serialize the
  // read-modify-write.
  std::array<int32_t, 65> h0{}, h1{}, h2{}, h3{};
  int32_t i = 0;
  for (; i + 4 <= num_elements; i += 4) {
    ++h0[PforTypeTraits<T>::BitsRequired(static_cast<UnsignedT>(values[i]) -
                                         unsigned_frame)];
    ++h1[PforTypeTraits<T>::BitsRequired(static_cast<UnsignedT>(values[i + 1]) -
                                         unsigned_frame)];
    ++h2[PforTypeTraits<T>::BitsRequired(static_cast<UnsignedT>(values[i + 2]) -
                                         unsigned_frame)];
    ++h3[PforTypeTraits<T>::BitsRequired(static_cast<UnsignedT>(values[i + 3]) -
                                         unsigned_frame)];
  }
  for (; i < num_elements; ++i) {
    ++h0[PforTypeTraits<T>::BitsRequired(static_cast<UnsignedT>(values[i]) -
                                         unsigned_frame)];
  }
  for (int b = 0; b <= 64; ++b) (*out)[b] = h0[b] + h1[b] + h2[b] + h3[b];
}

/// \brief The width that minimizes packed bits plus exception bits, and that
/// cost in `cost_bits`.
template <typename T>
BitWidthResult BestWidthFromHistogram(const std::array<int32_t, 65>& histogram,
                                      int32_t num_elements, int64_t* cost_bits) {
  constexpr uint8_t max_bits = PforTypeTraits<T>::kMaxBitWidth;

  int64_t best_cost = std::numeric_limits<int64_t>::max();
  uint8_t best_bit_width = max_bits;
  PforConstants::ExceptionCountType best_num_exceptions = 0;

  int64_t exceptions_above = num_elements;
  for (uint8_t b = 0; b <= max_bits; ++b) {
    exceptions_above -= histogram[b];

    // The count must fit in kMaxVectorSize. The full width has no exceptions.
    if (exceptions_above > PforConstants::kMaxVectorSize) continue;

    const int64_t total_cost =
        static_cast<int64_t>(num_elements) * b + exceptions_above * ExceptionBits<T>();
    if (total_cost < best_cost) {
      best_cost = total_cost;
      best_bit_width = b;
      best_num_exceptions =
          static_cast<PforConstants::ExceptionCountType>(exceptions_above);
    }
  }

  *cost_bits = best_cost;
  return {best_bit_width, best_num_exceptions};
}

template <typename T>
struct MinMax {
  T min = 0;
  T max = 0;
};

template <typename T>
struct FrameChoice {
  T frame_of_reference = 0;
  uint8_t bit_width = 0;
  PforConstants::ExceptionCountType num_exceptions = 0;
  int64_t cost_bits = std::numeric_limits<int64_t>::max();
};

/// \brief Take the minimum as the frame of reference, with the width that suits it.
template <typename T>
FrameChoice<T> ChooseFrameAndWidth(const T* values, int32_t num_elements,
                                   MinMax<T> bounds) {
  using UnsignedT = typename PforTypeTraits<T>::UnsignedType;

  const T min_val = bounds.min;
  const T max_val = bounds.max;

  const auto range = static_cast<UnsignedT>(max_val) - static_cast<UnsignedT>(min_val);
  if (range == 0) {
    FrameChoice<T> constant_choice;
    constant_choice.frame_of_reference = min_val;
    constant_choice.cost_bits = 0;
    return constant_choice;
  }

  std::array<int32_t, 65> histogram{};
  BuildResidualHistogram<T>(values, num_elements, min_val, &histogram);

  FrameChoice<T> best;
  best.frame_of_reference = min_val;
  int64_t cost_bits = 0;
  BitWidthResult r = BestWidthFromHistogram<T>(histogram, num_elements, &cost_bits);
  best.bit_width = r.bit_width;
  best.num_exceptions = r.num_exceptions;
  best.cost_bits = cost_bits;
  return best;
}

/// \brief Overload that computes the bounds.
template <typename T>
FrameChoice<T> ChooseFrameAndWidth(const T* values, int32_t num_elements) {
  MinMax<T> bounds{values[0], values[0]};
  for (int32_t i = 1; i < num_elements; ++i) {
    if (values[i] < bounds.min) bounds.min = values[i];
    if (values[i] > bounds.max) bounds.max = values[i];
  }
  return ChooseFrameAndWidth<T>(values, num_elements, bounds);
}

/// \brief Everything the encoder decided about one vector.
template <typename T>
struct PforVectorPlan {
  bool delta = false;
  T frame_of_reference = 0;
  /// Stored only when `delta` is set.
  T start_value = 0;
  uint8_t bit_width = 0;
  PforConstants::ExceptionCountType num_exceptions = 0;
  /// Packed bits, exception bits and the start value. The fixed vector header and
  /// the page's offset-table entry are left out, since every plan pays them.
  int64_t cost_bits = 0;
};

/// \brief Zigzag `value`, so that a small negative difference needs few bits.
/// Only EstimateDeltaCostBits uses it; nothing on the wire is zigzagged.
template <typename T>
typename PforTypeTraits<T>::UnsignedType ZigZag(T value) {
  using UnsignedT = typename PforTypeTraits<T>::UnsignedType;
  constexpr int kBits = static_cast<int>(sizeof(T)) * 8;
  const auto u = static_cast<UnsignedT>(value);
  const UnsignedT sign_mask = UnsignedT{0} - (u >> (kBits - 1));
  return static_cast<UnsignedT>((u << 1) ^ sign_mask);
}

/// \brief Backward differences of `values` and their bounds. deltas[0] is 0, since
/// the first value is the start value. The subtraction wraps.
template <typename T>
void ComputeDeltas(const T* values, int32_t num_elements, T* deltas, MinMax<T>* bounds) {
  using UnsignedT = typename PforTypeTraits<T>::UnsignedType;
  deltas[0] = 0;
  *bounds = MinMax<T>{0, 0};
  for (int32_t i = 1; i < num_elements; ++i) {
    const UnsignedT d =
        static_cast<UnsignedT>(values[i]) - static_cast<UnsignedT>(values[i - 1]);
    T signed_delta;
    std::memcpy(&signed_delta, &d, sizeof(T));
    deltas[i] = signed_delta;
    if (signed_delta < bounds->min) bounds->min = signed_delta;
    if (signed_delta > bounds->max) bounds->max = signed_delta;
  }
}

/// \brief Estimated bits to pack the differences of `values`, from a strided
/// sample costed with the same model. The differences are zigzagged, so a range
/// that straddles zero costs about what it does once a frame is subtracted.
template <typename T>
int64_t EstimateDeltaCostBits(const T* values, int32_t num_elements) {
  using UnsignedT = typename PforTypeTraits<T>::UnsignedType;
  constexpr int32_t kSampleTarget = 128;
  const int32_t stride = std::max(1, num_elements / kSampleTarget);

  std::array<std::array<int32_t, 65>, 4> h{};
  int32_t sampled = 0;
  for (int32_t i = stride; i < num_elements; i += stride) {
    const UnsignedT d =
        static_cast<UnsignedT>(values[i]) - static_cast<UnsignedT>(values[i - 1]);
    T signed_delta;
    std::memcpy(&signed_delta, &d, sizeof(T));
    ++h[sampled & 3][PforTypeTraits<T>::BitsRequired(ZigZag<T>(signed_delta))];
    ++sampled;
  }
  if (sampled == 0) return 0;

  std::array<int32_t, 65> histogram{};
  for (int b = 0; b <= 64; ++b) {
    histogram[b] = h[0][b] + h[1][b] + h[2][b] + h[3][b];
  }
  int64_t sample_cost = 0;
  BestWidthFromHistogram<T>(histogram, sampled, &sample_cost);

  // Both terms of the model are per element, so the cost scales with the count.
  return sample_cost * num_elements / sampled;
}

/// \brief Decide how to encode one vector.
///
/// \param[in] num_elements element count, > 0
/// \param[out] delta_scratch scratch for num_elements differences; on return it
///             holds the differences if the plan chose the delta mode, and is
///             clobbered either way
///
/// The cheaper of the plain and the delta plan is kept.
template <typename T>
PforVectorPlan<T> ChooseVectorPlan(const T* values, int32_t num_elements,
                                   T* delta_scratch, bool delta_enabled) {
  const FrameChoice<T> raw = ChooseFrameAndWidth<T>(values, num_elements);

  PforVectorPlan<T> plan;
  plan.delta = false;
  plan.frame_of_reference = raw.frame_of_reference;
  plan.bit_width = raw.bit_width;
  plan.num_exceptions = raw.num_exceptions;
  plan.cost_bits = raw.cost_bits;

  // One value has no difference, and a plan that costs nothing cannot be
  // improved on.
  if (!delta_enabled || num_elements < 2 || raw.cost_bits == 0) {
    return plan;
  }

  // A delta vector also stores its start value.
  const int64_t start_value_bits = static_cast<int64_t>(sizeof(T)) * 8;

  // Skip the delta search when the sampled estimate is not below the plain cost.
  // The estimate is a sample, so this can skip a delta plan that would be cheaper.
  if (EstimateDeltaCostBits<T>(values, num_elements) + start_value_bits >=
      plan.cost_bits) {
    return plan;
  }

  MinMax<T> delta_bounds;
  ComputeDeltas<T>(values, num_elements, delta_scratch, &delta_bounds);

  const FrameChoice<T> delta =
      ChooseFrameAndWidth<T>(delta_scratch, num_elements, delta_bounds);

  const int64_t delta_cost = delta.cost_bits + start_value_bits;
  if (delta_cost < plan.cost_bits) {
    plan.delta = true;
    plan.frame_of_reference = delta.frame_of_reference;
    plan.start_value = values[0];
    plan.bit_width = delta.bit_width;
    plan.num_exceptions = delta.num_exceptions;
    plan.cost_bits = delta_cost;
  }
  return plan;
}

}  // namespace arrow::util::pfor
