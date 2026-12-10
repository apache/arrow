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

// PFOR vector encode and decode; the format is described in pfor_internal.h.

#include "arrow/util/pfor/pfor_internal.h"

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <span>

#include "arrow/util/bit_stream_utils_internal.h"
#include "arrow/util/bit_util.h"
#include "arrow/util/bpacking_internal.h"
#include "arrow/util/endian.h"
#include "arrow/util/logging.h"
#include "arrow/util/macros.h"
#include "arrow/util/pfor/pfor_plan_internal.h"
#include "arrow/util/ubsan.h"

namespace arrow::util::pfor {

namespace {

// Exception values are converted to and from little-endian here. The packed
// residuals need no conversion: BitWriter and unpack both use little-endian order.
template <typename T>
void StoreLittleEndianArray(const T* values, int64_t num_values, uint8_t* output) {
  if constexpr (ARROW_LITTLE_ENDIAN == 1) {
    std::memcpy(output, values, static_cast<size_t>(num_values) * sizeof(T));
  } else {
    for (int64_t i = 0; i < num_values; ++i) {
      util::SafeStore(output + i * sizeof(T), bit_util::ToLittleEndian(values[i]));
    }
  }
}

}  // namespace

template <typename T>
PforEncodedVector<T> PforCompression<T>::EncodeVector(const T* values,
                                                      int32_t num_elements,
                                                      const PforEncodeOptions& options) {
  ARROW_DCHECK(num_elements > 0);

  // ChooseVectorPlan writes the differences here, and the residuals overwrite
  // them in place, since residual i is computed from element i only. Vectors up
  // to kPforVectorSize use the stack.
  constexpr int32_t kFull = static_cast<int32_t>(PforConstants::kPforVectorSize);
  T stack_scratch[kFull];
  std::vector<T> heap_scratch;
  T* scratch = stack_scratch;
  if (num_elements > kFull) {
    heap_scratch.resize(num_elements);
    scratch = heap_scratch.data();
  }

  const PforVectorPlan<T> plan = ChooseVectorPlan<T>(
      values, num_elements, scratch, options.delta_enabled, options.force_delta);
  const T* source = plan.delta ? scratch : values;

  PforEncodedVector<T> result;
  result.mutable_info() = PforVectorInfo<T>(plan.frame_of_reference, plan.bit_width,
                                            plan.num_exceptions, plan.delta);
  result.set_start_value(plan.start_value);

  // Subtract the frame and collect the exceptions. The subtraction wraps, so a
  // value below a frame above the minimum fails the same mask test as one above
  // the window.
  auto* residuals = reinterpret_cast<UnsignedT*>(scratch);
  const auto unsigned_frame = static_cast<UnsignedT>(plan.frame_of_reference);
  const uint8_t bit_width = plan.bit_width;

  if (plan.num_exceptions > 0) {
    result.mutable_exception_positions().reserve(plan.num_exceptions);
    result.mutable_exception_values().reserve(plan.num_exceptions);

    const UnsignedT mask = (bit_width >= PforTypeTraits<T>::kMaxBitWidth)
                               ? static_cast<UnsignedT>(-1)
                               : (static_cast<UnsignedT>(1) << bit_width) - 1;

    for (int32_t i = 0; i < num_elements; ++i) {
      const T value = source[i];
      UnsignedT residual = static_cast<UnsignedT>(value) - unsigned_frame;
      if (residual > mask) {
        result.mutable_exception_positions().push_back(
            static_cast<PforConstants::PositionType>(i));
        // In a delta vector the exception is a difference.
        result.mutable_exception_values().push_back(value);
        residual = 0;
      }
      residuals[i] = residual;
    }
  } else {
    for (int32_t i = 0; i < num_elements; ++i) {
      residuals[i] = static_cast<UnsignedT>(source[i]) - unsigned_frame;
    }
  }

  if (bit_width > 0) {
    int64_t packed_size =
        bit_util::BytesForBits(static_cast<int64_t>(num_elements) * bit_width);
    result.mutable_packed_values().resize(static_cast<size_t>(packed_size), 0);

    bit_util::BitWriter writer(result.mutable_packed_values().data(),
                               static_cast<int>(packed_size));
    for (int32_t i = 0; i < num_elements; ++i) {
      writer.PutValue(static_cast<uint64_t>(residuals[i]), bit_width);
    }
    writer.Flush();
  }

  return result;
}

template <typename T>
Result<int64_t> PforCompression<T>::DecodeVector(std::span<const uint8_t> data,
                                                 int32_t num_elements, T* values) {
  ARROW_ASSIGN_OR_RAISE(auto info, PforVectorInfo<T>::Load(data));
  const int64_t info_bytes = info.stored_bytes();
  if (info_bytes > static_cast<int64_t>(data.size())) {
    return Status::Invalid("PFOR vector needs ", info_bytes,
                           " bytes of metadata but only ", data.size(), " remain");
  }
  const uint8_t* read_ptr = data.data() + PforVectorInfo<T>::kStoredSize;

  T start_value = 0;
  if (info.is_delta()) {
    start_value = bit_util::FromLittleEndian(util::SafeLoadAs<T>(read_ptr));
    read_ptr += sizeof(T);
  }

  // Check the header's counts against `values` and `data` before using them.
  if (info.num_exceptions() > num_elements) {
    return Status::Invalid("PFOR vector has ", info.num_exceptions(),
                           " exceptions but only ", num_elements, " elements");
  }
  const int64_t packed_bytes =
      bit_util::BytesForBits(static_cast<int64_t>(num_elements) * info.bit_width());
  const int64_t exception_bytes =
      info.num_exceptions() *
      (static_cast<int64_t>(sizeof(PforConstants::PositionType)) + sizeof(T));
  if (info_bytes + packed_bytes + exception_bytes > static_cast<int64_t>(data.size())) {
    return Status::Invalid("PFOR vector needs ",
                           info_bytes + packed_bytes + exception_bytes,
                           " bytes but only ", data.size(), " remain");
  }

  // Width 0 without exceptions.
  if (info.bit_width() == 0 && info.num_exceptions() == 0) {
    if (info.is_delta()) {
      // Every difference, slot 0's included, is the frame, so value i is
      // start + (i + 1) * frame. The encoder writes such a vector only with frame
      // 0, but any frame must decode this way.
      const auto step = static_cast<UnsignedT>(info.frame_of_reference());
      auto acc = static_cast<UnsignedT>(start_value);
      for (int32_t i = 0; i < num_elements; ++i) {
        acc += step;
        std::memcpy(&values[i], &acc, sizeof(T));
      }
    } else {
      std::fill(values, values + num_elements, info.frame_of_reference());
    }
    return info_bytes;
  }

  if (info.bit_width() > 0) {
    const auto unsigned_for = static_cast<UnsignedT>(info.frame_of_reference());

    // The SIMD unpackers load whole windows, so they get the page bytes after
    // this vector's header as their read bound: `data` runs to the end of the
    // page. The bound starts at `info_bytes`, after the variable header fields.
    const auto readable_bytes = static_cast<int>(std::min<int64_t>(
        static_cast<int64_t>(data.size()) - info_bytes, std::numeric_limits<int>::max()));

    if (unsigned_for == 0) {
      // Frame 0: unpack into the output, whose bits are the same as UnsignedT's.
      arrow::internal::unpack(
          read_ptr, reinterpret_cast<UnsignedT*>(values),
          arrow::internal::UnpackOptions{static_cast<int>(num_elements), info.bit_width(),
                                         /*bit_offset=*/0, readable_bytes});
    } else {
      // The frame is added modulo 2^bits.
      arrow::internal::unpack_bias(
          read_ptr, reinterpret_cast<UnsignedT*>(values),
          arrow::internal::UnpackOptions{static_cast<int>(num_elements), info.bit_width(),
                                         /*bit_offset=*/0, readable_bytes},
          unsigned_for);
    }

    read_ptr += packed_bytes;
  } else {
    // Width 0 with exceptions.
    std::fill(values, values + num_elements, info.frame_of_reference());
  }

  const PforConstants::ExceptionCountType num_exceptions = info.num_exceptions();
  if (num_exceptions > 0) {
    const uint8_t* positions_ptr = read_ptr;
    read_ptr += num_exceptions * sizeof(PforConstants::PositionType);

    const uint8_t* values_ptr = read_ptr;
    read_ptr += num_exceptions * sizeof(T);

    // Bounds-check the positions with a max reduction first, which vectorizes;
    // a check inside the patch loop would not.
    PforConstants::PositionType max_position = 0;
    for (PforConstants::ExceptionCountType i = 0; i < num_exceptions; ++i) {
      max_position = std::max(
          max_position,
          bit_util::FromLittleEndian(util::SafeLoadAs<PforConstants::PositionType>(
              positions_ptr + i * sizeof(PforConstants::PositionType))));
    }
    if (max_position >= num_elements) {
      return Status::Invalid("PFOR exception position ", max_position,
                             " is outside a vector of ", num_elements, " elements");
    }

    for (PforConstants::ExceptionCountType i = 0; i < num_exceptions; ++i) {
      PforConstants::PositionType pos =
          bit_util::FromLittleEndian(util::SafeLoadAs<PforConstants::PositionType>(
              positions_ptr + i * sizeof(PforConstants::PositionType)));
      T value =
          bit_util::FromLittleEndian(util::SafeLoadAs<T>(values_ptr + i * sizeof(T)));
      values[static_cast<size_t>(pos)] = value;
    }
  }

  // A delta vector is summed after the patch, since its exceptions are
  // differences. The sum wraps in the unsigned type, as the encoder's
  // differences did.
  if (info.is_delta()) {
    auto acc = static_cast<UnsignedT>(start_value);
    for (int32_t i = 0; i < num_elements; ++i) {
      acc += static_cast<UnsignedT>(values[i]);
      std::memcpy(&values[i], &acc, sizeof(T));
    }
  }

  return static_cast<int64_t>(read_ptr - data.data());
}

template <typename T>
int64_t PforCompression<T>::SerializedVectorSize(const PforEncodedVector<T>& vec,
                                                 int32_t num_elements) {
  int64_t size = vec.info().stored_bytes();
  if (vec.info().bit_width() > 0) {
    size += bit_util::BytesForBits(static_cast<int64_t>(num_elements) *
                                   vec.info().bit_width());
  }
  size += vec.info().num_exceptions() *
          static_cast<int64_t>(sizeof(PforConstants::PositionType));
  size += vec.info().num_exceptions() * static_cast<int64_t>(sizeof(T));
  return size;
}

template <typename T>
Result<int64_t> PforCompression<T>::SerializeVector(const PforEncodedVector<T>& vec,
                                                    int32_t num_elements,
                                                    std::span<uint8_t> dest) {
  const int64_t needed = SerializedVectorSize(vec, num_elements);
  if (static_cast<int64_t>(dest.size()) < needed) {
    return Status::Invalid("PFOR vector needs ", needed, " bytes to serialize but only ",
                           dest.size(), " remain");
  }

  // `needed` is computed from bit_width and num_exceptions, while the copies
  // below take their lengths from the sections themselves, so a vector whose
  // info disagrees with its sections would write past `needed` bytes.
  const int64_t expected_packed_bytes =
      vec.info().bit_width() > 0
          ? bit_util::BytesForBits(static_cast<int64_t>(num_elements) *
                                   vec.info().bit_width())
          : 0;
  if (static_cast<int64_t>(vec.packed_values().size()) != expected_packed_bytes) {
    return Status::Invalid("PFOR vector has ", vec.packed_values().size(),
                           " packed bytes but bit_width ",
                           static_cast<int>(vec.info().bit_width()), " over ",
                           num_elements, " elements needs ", expected_packed_bytes);
  }
  if (vec.exception_positions().size() != vec.info().num_exceptions() ||
      vec.exception_values().size() != vec.info().num_exceptions()) {
    return Status::Invalid("PFOR vector claims ", vec.info().num_exceptions(),
                           " exceptions but carries ", vec.exception_positions().size(),
                           " positions and ", vec.exception_values().size(), " values");
  }

  uint8_t* write_ptr = dest.data();

  vec.info().Store(std::span<uint8_t>(write_ptr, PforVectorInfo<T>::kStoredSize));
  write_ptr += PforVectorInfo<T>::kStoredSize;

  if (vec.info().is_delta()) {
    util::SafeStore(write_ptr, bit_util::ToLittleEndian(vec.start_value()));
    write_ptr += sizeof(T);
  }

  if (vec.info().bit_width() > 0) {
    std::memcpy(write_ptr, vec.packed_values().data(), vec.packed_values().size());
    write_ptr += vec.packed_values().size();
  }

  if (vec.info().num_exceptions() > 0) {
    StoreLittleEndianArray(vec.exception_positions().data(), vec.info().num_exceptions(),
                           write_ptr);
    write_ptr += vec.info().num_exceptions() * sizeof(PforConstants::PositionType);

    StoreLittleEndianArray(vec.exception_values().data(), vec.info().num_exceptions(),
                           write_ptr);
    write_ptr += vec.info().num_exceptions() * sizeof(T);
  }

  return static_cast<int64_t>(write_ptr - dest.data());
}

// Explicit template instantiations
template class PforCompression<int32_t>;
template class PforCompression<int64_t>;

}  // namespace arrow::util::pfor
