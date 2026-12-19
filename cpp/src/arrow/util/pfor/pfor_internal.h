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

// PFOR (patched frame of reference) for INT32 and INT64. This comment is the
// codec's format reference; the other PFOR files point here. Every field is
// little-endian. The decoder reads the page with unaligned little-endian loads,
// so it works on big-endian hosts and on pages at any address, and it reads no
// byte past the span it is given; callers need no padding.
//
// Page: packing_mode u8, log_vector_size u8, value_byte_width u8,
// num_elements i32, then one u32 offset per vector, counted from the start of the
// offset array, then the vectors.
//
// Vector: frame_of_reference T, width byte, num_exceptions u16, the start value T
// (delta vectors only), the packed residuals, the exception positions u16 and the
// exception values T. Bits 0..6 of the width byte are the width, 0 to 64; bit 7
// marks a delta vector, whose packed values are backward differences summed from
// the start value after the exceptions are patched in. Packing mode 0, the only
// one, packs the residuals sequentially, least significant bit first.

#pragma once

#include <cstdint>
#include <cstring>
#include <span>
#include <vector>

#include "arrow/result.h"
#include "arrow/status.h"
#include "arrow/util/endian.h"
#include "arrow/util/logging.h"
#include "arrow/util/pfor/pfor_constants_internal.h"
#include "arrow/util/ubsan.h"
#include "arrow/util/visibility.h"

namespace arrow::util::pfor {

/// \brief The fixed fields at the start of a vector; see the file comment.
template <typename T>
class PforVectorInfo {
 public:
  static constexpr uint8_t kBitWidthMask = 0x7F;
  static constexpr uint8_t kDeltaFlag = 0x80;

  PforVectorInfo() = default;
  PforVectorInfo(T frame_of_reference, uint8_t bit_width,
                 PforConstants::ExceptionCountType num_exceptions, bool is_delta = false)
      : frame_of_reference_(frame_of_reference),
        bit_width_(bit_width),
        num_exceptions_(num_exceptions),
        is_delta_(is_delta) {}

  T frame_of_reference() const { return frame_of_reference_; }
  uint8_t bit_width() const { return bit_width_; }
  PforConstants::ExceptionCountType num_exceptions() const { return num_exceptions_; }
  bool is_delta() const { return is_delta_; }

  /// \brief Bytes of the vector header, the start value of a delta vector
  /// included.
  int64_t stored_bytes() const {
    return kStoredSize + (is_delta_ ? static_cast<int64_t>(sizeof(T)) : 0);
  }

  /// \brief Store this info to a byte buffer (little-endian)
  void Store(std::span<uint8_t> dest) const {
    // A width above the maximum would spill into the delta flag.
    ARROW_DCHECK_LE(bit_width_, PforTypeTraits<T>::kMaxBitWidth);
    uint8_t* ptr = dest.data();
    util::SafeStore(ptr, bit_util::ToLittleEndian(frame_of_reference_));
    ptr[sizeof(T)] =
        static_cast<uint8_t>((bit_width_ & kBitWidthMask) | (is_delta_ ? kDeltaFlag : 0));
    util::SafeStore(ptr + sizeof(T) + 1, bit_util::ToLittleEndian(num_exceptions_));
  }

  /// \brief Load this info from a byte buffer (little-endian)
  static Result<PforVectorInfo> Load(std::span<const uint8_t> src) {
    if (src.size() < static_cast<size_t>(kStoredSize)) {
      return Status::Invalid("PFOR vector info buffer too small: ", src.size(), " < ",
                             kStoredSize);
    }
    PforVectorInfo info;
    const uint8_t* ptr = src.data();
    info.frame_of_reference_ = bit_util::FromLittleEndian(util::SafeLoadAs<T>(ptr));
    const uint8_t packed_bit_width = ptr[sizeof(T)];
    info.bit_width_ = static_cast<uint8_t>(packed_bit_width & kBitWidthMask);
    info.is_delta_ = (packed_bit_width & kDeltaFlag) != 0;
    info.num_exceptions_ = bit_util::FromLittleEndian(
        util::SafeLoadAs<PforConstants::ExceptionCountType>(ptr + sizeof(T) + 1));
    if (info.bit_width_ > PforTypeTraits<T>::kMaxBitWidth) {
      return Status::Invalid("PFOR bit_width out of range: ",
                             static_cast<int>(info.bit_width_));
    }
    if (info.num_exceptions_ > PforConstants::kMaxVectorSize) {
      return Status::Invalid("PFOR num_exceptions exceeds the maximum vector size: ",
                             info.num_exceptions_);
    }
    return info;
  }

  static constexpr int64_t kStoredSize = PforTypeTraits<T>::kVectorInfoSize;

 private:
  T frame_of_reference_ = 0;
  uint8_t bit_width_ = 0;
  PforConstants::ExceptionCountType num_exceptions_ = 0;
  bool is_delta_ = false;

  static_assert(kStoredSize == sizeof(frame_of_reference_) + sizeof(bit_width_) +
                                   sizeof(num_exceptions_),
                "kStoredSize must match the fields Store writes and Load reads");
};

/// \brief A PFOR-encoded vector with all its data sections
template <typename T>
class PforEncodedVector {
 public:
  PforEncodedVector() = default;

  const PforVectorInfo<T>& info() const { return info_; }
  PforVectorInfo<T>& mutable_info() { return info_; }

  const std::vector<uint8_t>& packed_values() const { return packed_values_; }
  std::vector<uint8_t>& mutable_packed_values() { return packed_values_; }

  const std::vector<PforConstants::PositionType>& exception_positions() const {
    return exception_positions_;
  }
  std::vector<PforConstants::PositionType>& mutable_exception_positions() {
    return exception_positions_;
  }

  const std::vector<T>& exception_values() const { return exception_values_; }
  std::vector<T>& mutable_exception_values() { return exception_values_; }

  /// \brief First value of the vector; stored only when info().is_delta().
  T start_value() const { return start_value_; }
  void set_start_value(T start_value) { start_value_ = start_value; }

 private:
  PforVectorInfo<T> info_;
  T start_value_ = 0;
  std::vector<uint8_t> packed_values_;
  std::vector<PforConstants::PositionType> exception_positions_;
  std::vector<T> exception_values_;
};

/// \brief What the encoder may choose for a page. A decoder learns each vector's
/// mode from the vector's header.
struct PforEncodeOptions {
  bool delta_enabled = true;
  /// Choose the delta mode for every vector that can take it, whatever it costs.
  /// For tests and benchmarks; no writer option sets it.
  bool force_delta = false;
};

/// \brief PFOR compression and decompression algorithms
///
/// \tparam T the integer type (int32_t or int64_t)
template <typename T>
class ARROW_EXPORT PforCompression {
 public:
  using UnsignedT = typename PforTypeTraits<T>::UnsignedType;

  /// \brief Encode a single vector of integers
  ///
  /// The cost model decides per vector whether to difference the values first
  /// and where to put the frame of reference; see ChooseVectorPlan.
  ///
  /// \param[in] values input integer values
  /// \param[in] num_elements number of elements (up to vector_size)
  /// \param[in] options what the encoder is allowed to choose
  /// \pre num_elements > 0; there is no frame of reference for an empty vector
  /// \return the encoded vector with all sections
  static PforEncodedVector<T> EncodeVector(const T* values, int32_t num_elements,
                                           const PforEncodeOptions& options = {});

  /// \brief Decode a single vector from compressed data
  ///
  /// \param[in] data span over the compressed vector data
  /// \param[in] num_elements number of elements in this vector
  /// \param[out] values output buffer for num_elements decoded integers
  /// \return number of bytes consumed from data, or error
  static Result<int64_t> DecodeVector(std::span<const uint8_t> data, int32_t num_elements,
                                      T* values);

  static int64_t SerializedVectorSize(const PforEncodedVector<T>& vec,
                                      int32_t num_elements);

  /// \brief Serialize an encoded vector to a byte buffer
  ///
  /// \param[in] vec the encoded vector
  /// \param[in] num_elements number of elements
  /// \param[out] dest output buffer, at least SerializedVectorSize() bytes
  /// \return number of bytes written, or an error if `dest` is too small
  static Result<int64_t> SerializeVector(const PforEncodedVector<T>& vec,
                                         int32_t num_elements, std::span<uint8_t> dest);
};

}  // namespace arrow::util::pfor
