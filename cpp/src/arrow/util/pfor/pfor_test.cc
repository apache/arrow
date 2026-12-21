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

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <limits>
#include <numeric>
#include <random>
#include <span>
#include <string>
#include <vector>

#include "arrow/testing/gtest_util.h"
#include "arrow/util/logging.h"
#include "arrow/util/pfor/pfor_internal.h"
#include "arrow/util/pfor/pfor_wrapper_internal.h"

namespace arrow::util::pfor {

// ----------------------------------------------------------------------
// Test fixture
//
// PFOR is instantiated for int32_t and int64_t, and the two differ in the
// widths of the frame of reference, the packed residuals and the exception values,
// so nearly every test here belongs to both. The helpers hide the width
// arithmetic; tests that poke at particular byte offsets derive them from
// sizeof(T) and kStoredSize rather than writing them out.

template <typename T>
class PforTest : public ::testing::Test {
 protected:
  using UnsignedT = typename PforTypeTraits<T>::UnsignedType;

  /// Encode, serialize and decode a single vector, checking that it round-trips.
  ///
  /// \param[out] encoded_out the encoded form, for tests that assert on its
  ///             metadata; may be null
  void RoundTripVector(const std::vector<T>& values,
                       PforEncodedVector<T>* encoded_out = nullptr) {
    const auto num_elements = static_cast<int32_t>(values.size());
    auto encoded = PforCompression<T>::EncodeVector(values.data(), num_elements);

    const int64_t needed =
        PforCompression<T>::SerializedVectorSize(encoded, num_elements);
    std::vector<uint8_t> buffer(needed);
    ASSERT_OK_AND_ASSIGN(const int64_t written, PforCompression<T>::SerializeVector(
                                                    encoded, num_elements, buffer));
    ASSERT_EQ(needed, written);

    std::vector<T> decoded(values.size());
    ASSERT_OK(PforCompression<T>::DecodeVector(buffer, num_elements, decoded.data()));
    ASSERT_EQ(values, decoded);

    if (encoded_out != nullptr) {
      *encoded_out = std::move(encoded);
    }
  }

  /// Encode and decode a whole page, checking that it round-trips and stays
  /// inside the bound the encoder allocates from.
  ///
  /// \param[out] comp_size_out the compressed size, for tests that assert on
  ///             the compression ratio; may be null
  void RoundTripPage(const std::vector<T>& values, int64_t* comp_size_out = nullptr) {
    const auto num_values = static_cast<int32_t>(values.size());
    ASSERT_OK_AND_ASSIGN(const int64_t max_size,
                         PforWrapper<T>::GetMaxCompressedSize(num_values));
    std::vector<uint8_t> compressed(max_size);
    int64_t comp_size = max_size;
    ASSERT_OK(
        PforWrapper<T>::Encode(values.data(), num_values, compressed.data(), &comp_size));
    ASSERT_GT(comp_size, 0);
    ASSERT_LE(comp_size, max_size);

    std::vector<T> decoded(values.size());
    ASSERT_OK(
        PforWrapper<T>::Decode(compressed.data(), comp_size, num_values, decoded.data()));
    ASSERT_EQ(values, decoded);

    if (comp_size_out != nullptr) {
      *comp_size_out = comp_size;
    }
  }

  /// Offset of the first vector in a single-vector page: header, then the
  /// one-entry offset array.
  static constexpr int64_t kFirstVectorOffset =
      PforConstants::kHeaderSize +
      static_cast<int64_t>(sizeof(PforConstants::OffsetType));

  /// Offsets of the PforVectorInfo fields, relative to the start of a vector.
  static constexpr int64_t kBitWidthOffset = static_cast<int64_t>(sizeof(T));
  static constexpr int64_t kNumExceptionsOffset = kBitWidthOffset + 1;

  static std::vector<T> RandomValues(int32_t num_values, T min, T max, uint32_t seed) {
    std::vector<T> values(num_values);
    std::mt19937 rng(seed);
    std::uniform_int_distribution<T> dist(min, max);
    for (auto& v : values) v = dist(rng);
    return values;
  }
};

using PforTypes = ::testing::Types<int32_t, int64_t>;
TYPED_TEST_SUITE(PforTest, PforTypes);

namespace {

void StoreLE32(uint8_t* dest, uint32_t value) {
  for (int i = 0; i < 4; ++i) {
    dest[i] = static_cast<uint8_t>(value >> (8 * i));
  }
}

/// Encode `values` and return the compressed bytes, sized exactly.
template <typename T>
std::vector<uint8_t> EncodePage(const std::vector<T>& values) {
  const auto num_values = static_cast<int32_t>(values.size());
  int64_t comp_size = PforWrapper<T>::GetMaxCompressedSize(num_values).ValueOrDie();
  std::vector<uint8_t> compressed(comp_size);
  ARROW_CHECK_OK(
      PforWrapper<T>::Encode(values.data(), num_values, compressed.data(), &comp_size));
  compressed.resize(comp_size);
  return compressed;
}

}  // namespace

// ----------------------------------------------------------------------
// Constants Tests

TEST(PforConstantsTest, VectorInfoSizesMatchTheWireLayout) {
  EXPECT_EQ(PforTypeTraits<int32_t>::kVectorInfoSize, 7);
  EXPECT_EQ(PforTypeTraits<int64_t>::kVectorInfoSize, 11);
}

// ----------------------------------------------------------------------
// BitsRequired Tests

TYPED_TEST(PforTest, BitsRequiredCountsSignificantBits) {
  using T = TypeParam;
  using UnsignedT = typename PforTypeTraits<T>::UnsignedType;

  EXPECT_EQ(PforTypeTraits<T>::BitsRequired(0), 0);
  EXPECT_EQ(PforTypeTraits<T>::BitsRequired(1), 1);
  EXPECT_EQ(PforTypeTraits<T>::BitsRequired(2), 2);
  EXPECT_EQ(PforTypeTraits<T>::BitsRequired(3), 2);
  EXPECT_EQ(PforTypeTraits<T>::BitsRequired(255), 8);
  EXPECT_EQ(PforTypeTraits<T>::BitsRequired(256), 9);
  EXPECT_EQ(PforTypeTraits<T>::BitsRequired(std::numeric_limits<UnsignedT>::max()),
            PforTypeTraits<T>::kMaxBitWidth);
}

// ----------------------------------------------------------------------
// VectorInfo Serialization Tests

TYPED_TEST(PforTest, VectorInfoRoundTrip) {
  using T = TypeParam;
  PforVectorInfo<T> info(-42, 17, 300);

  std::vector<uint8_t> buf(PforVectorInfo<T>::kStoredSize);
  info.Store(buf);
  ASSERT_OK_AND_ASSIGN(auto loaded, PforVectorInfo<T>::Load(buf));

  EXPECT_EQ(loaded.frame_of_reference(), -42);
  EXPECT_EQ(loaded.bit_width(), 17);
  EXPECT_EQ(loaded.num_exceptions(), 300);
}

// The extremes of every field at once: the widest frame of reference the type
// can hold and the full bit width, which the width field must hold up to 64.
TYPED_TEST(PforTest, VectorInfoRoundTripAtFieldExtremes) {
  using T = TypeParam;
  constexpr T kFrameOfReference = std::numeric_limits<T>::min();
  PforVectorInfo<T> info(kFrameOfReference, PforTypeTraits<T>::kMaxBitWidth, 30000);

  std::vector<uint8_t> buf(PforVectorInfo<T>::kStoredSize);
  info.Store(buf);
  ASSERT_OK_AND_ASSIGN(auto loaded, PforVectorInfo<T>::Load(buf));

  EXPECT_EQ(loaded.frame_of_reference(), kFrameOfReference);
  EXPECT_EQ(loaded.bit_width(), PforTypeTraits<T>::kMaxBitWidth);
  EXPECT_EQ(loaded.num_exceptions(), 30000);
}

// Every element of a maximum-size vector can be an exception, so the count has
// to reach kMaxVectorSize.
TYPED_TEST(PforTest, VectorInfoNumExceptionsAtMaxVectorSize) {
  using T = TypeParam;
  PforVectorInfo<T> info(0, 3, PforConstants::kMaxVectorSize);

  std::vector<uint8_t> buf(PforVectorInfo<T>::kStoredSize);
  info.Store(buf);
  ASSERT_OK_AND_ASSIGN(auto loaded, PforVectorInfo<T>::Load(buf));

  EXPECT_EQ(loaded.num_exceptions(), PforConstants::kMaxVectorSize);
}

TYPED_TEST(PforTest, VectorInfoRejectsNumExceptionsAboveMaxVectorSize) {
  using T = TypeParam;
  // [FOR] [bit_width 1B] [num_exceptions 2B], with a count no vector can have.
  std::vector<uint8_t> buf(PforVectorInfo<T>::kStoredSize, 0);
  buf[TestFixture::kBitWidthOffset] = 3;
  buf[TestFixture::kNumExceptionsOffset] = 0xFF;
  buf[TestFixture::kNumExceptionsOffset + 1] = 0xFF;
  ASSERT_RAISES(Invalid, PforVectorInfo<T>::Load(buf));
}

TYPED_TEST(PforTest, VectorInfoRejectsTheReservedBitOfTheBitWidth) {
  using T = TypeParam;
  // A valid width with bit 7 set, which marks a difference vector in the delta
  // mode and must not be read as a plain one.
  std::vector<uint8_t> buf(PforVectorInfo<T>::kStoredSize, 0);
  buf[TestFixture::kBitWidthOffset] = 0x80 | 3;
  ASSERT_RAISES(Invalid, PforVectorInfo<T>::Load(buf));
}

TYPED_TEST(PforTest, VectorInfoRejectsAWidthAboveTheType) {
  using T = TypeParam;
  std::vector<uint8_t> buf(PforVectorInfo<T>::kStoredSize, 0);
  buf[TestFixture::kBitWidthOffset] = PforTypeTraits<T>::kMaxBitWidth + 1;
  ASSERT_RAISES(Invalid, PforVectorInfo<T>::Load(buf));
}

TYPED_TEST(PforTest, VectorInfoRejectsUndersizedBuffer) {
  using T = TypeParam;
  std::vector<uint8_t> buf(PforVectorInfo<T>::kStoredSize - 1, 0);
  ASSERT_RAISES(Invalid, PforVectorInfo<T>::Load(buf));
}

// ----------------------------------------------------------------------
// Cost Model Tests

TYPED_TEST(PforTest, CostModelPacksIdenticalResidualsAtWidthZero) {
  using T = TypeParam;
  using UnsignedT = typename PforTypeTraits<T>::UnsignedType;
  // All deltas are 0 => bit_width should be 0, no exceptions
  std::vector<UnsignedT> deltas(100, 0);
  auto result = PforCompression<T>::FindOptimalBitWidth(deltas.data(), 100);
  EXPECT_EQ(result.bit_width, 0);
  EXPECT_EQ(result.num_exceptions, 0);
}

TYPED_TEST(PforTest, CostModelPatchesASingleOutlier) {
  using T = TypeParam;
  using UnsignedT = typename PforTypeTraits<T>::UnsignedType;
  // 99 values fit in 3 bits, 1 outlier needs 16 bits
  std::vector<UnsignedT> deltas(100, 5);  // all fit in 3 bits
  deltas[50] = 50000;                     // outlier: 16 bits
  auto result = PforCompression<T>::FindOptimalBitWidth(deltas.data(), 100);
  // An exception costs a 16-bit position plus a full-width value, so at
  // bit_width=3 the vector costs 100*3 + 1*(16 + 8*sizeof(T)) bits, against
  // 100*16 at bit_width=16. Patching the one outlier wins for both widths of T.
  EXPECT_EQ(result.bit_width, 3);
  EXPECT_EQ(result.num_exceptions, 1);
}

TYPED_TEST(PforTest, CostModelTakesNoExceptionsInANarrowRange) {
  using T = TypeParam;
  using UnsignedT = typename PforTypeTraits<T>::UnsignedType;
  // All values fit in 8 bits
  std::vector<UnsignedT> deltas(100);
  for (int32_t i = 0; i < 100; ++i) deltas[i] = i * 2;
  auto result = PforCompression<T>::FindOptimalBitWidth(deltas.data(), 100);
  EXPECT_EQ(result.num_exceptions, 0);
  EXPECT_LE(result.bit_width, 8);
}

// The cost the width search minimises, packed bits plus exception bits, plus the
// fixed vector header is the stored size of the vector. The packed bits round up
// to a whole byte when stored.
TYPED_TEST(PforTest, PlannedSizeMatchesEncodedSize) {
  using T = TypeParam;
  using U = typename PforTypeTraits<T>::UnsignedType;
  constexpr int32_t kN = static_cast<int32_t>(PforConstants::kPforVectorSize);
  std::vector<std::vector<T>> inputs;
  inputs.emplace_back(kN, static_cast<T>(42));
  inputs.emplace_back(kN);
  std::iota(inputs.back().begin(), inputs.back().end(), static_cast<T>(1000));
  inputs.push_back(this->RandomValues(kN, 0, 1000, 7));
  inputs.push_back(this->RandomValues(kN, 100, 163, 9));
  inputs.back().front() = 0;
  inputs.back().back() = 1'000'000;
  inputs.push_back(this->RandomValues(kN, std::numeric_limits<T>::min(),
                                      std::numeric_limits<T>::max(), 3));
  inputs.push_back(std::vector<T>{5, 9, 2});

  for (size_t i = 0; i < inputs.size(); ++i) {
    SCOPED_TRACE("input " + std::to_string(i));
    const std::vector<T>& values = inputs[i];
    const auto n = static_cast<int32_t>(values.size());
    const auto frame = static_cast<U>(*std::min_element(values.begin(), values.end()));
    std::vector<U> residuals(n);
    for (int32_t j = 0; j < n; ++j) residuals[j] = static_cast<U>(values[j]) - frame;
    const BitWidthResult plan =
        PforCompression<T>::FindOptimalBitWidth(residuals.data(), n);
    const int64_t packed_bits = static_cast<int64_t>(n) * plan.bit_width;
    ASSERT_EQ((plan.cost_bits - packed_bits) % 8, 0);
    const int64_t planned = PforVectorInfo<T>::kStoredSize +
                            (plan.cost_bits - packed_bits) / 8 + (packed_bits + 7) / 8;

    const auto encoded = PforCompression<T>::EncodeVector(values.data(), n);
    EXPECT_EQ(encoded.info().bit_width(), plan.bit_width);
    EXPECT_EQ(planned, PforCompression<T>::SerializedVectorSize(encoded, n));
  }
}

// ----------------------------------------------------------------------
// Vector Encode/Decode Round-Trip Tests

TYPED_TEST(PforTest, SequenceTakesItsMinimumAsTheFrame) {
  using T = TypeParam;
  std::vector<T> values(64);
  std::iota(values.begin(), values.end(), 100);

  PforEncodedVector<T> encoded;
  this->RoundTripVector(values, &encoded);
  EXPECT_EQ(encoded.info().frame_of_reference(), 100);
  EXPECT_EQ(encoded.info().num_exceptions(), 0);
}

TYPED_TEST(PforTest, OutlierBecomesAnException) {
  using T = TypeParam;
  std::vector<T> values = {100, 102, 101, 103, 100, 99, 50000, 104};

  PforEncodedVector<T> encoded;
  this->RoundTripVector(values, &encoded);
  EXPECT_EQ(encoded.info().frame_of_reference(), 99);
  EXPECT_GT(encoded.info().num_exceptions(), 0);
}

TYPED_TEST(PforTest, IdenticalValuesPackAtWidthZero) {
  using T = TypeParam;
  std::vector<T> values(100, 42);

  PforEncodedVector<T> encoded;
  this->RoundTripVector(values, &encoded);
  EXPECT_EQ(encoded.info().bit_width(), 0);
  EXPECT_EQ(encoded.info().num_exceptions(), 0);
}

TYPED_TEST(PforTest, NegativeValuesTakeTheirMinimumAsTheFrame) {
  using T = TypeParam;
  std::vector<T> values = {-100, -50, -200, -1, -150};

  PforEncodedVector<T> encoded;
  this->RoundTripVector(values, &encoded);
  EXPECT_EQ(encoded.info().frame_of_reference(), -200);
}

// The frame of reference is subtracted in the unsigned domain, so a vector
// spanning the whole range of T has residuals that only wrap to the right answer.
TYPED_TEST(PforTest, VectorSpanningTheTypeRangeRoundTrips) {
  using T = TypeParam;
  std::vector<T> values = {std::numeric_limits<T>::min(), std::numeric_limits<T>::max(),
                           0, -1, 1};
  this->RoundTripVector(values);
}

// ----------------------------------------------------------------------
// Page-Level Wrapper Tests

TYPED_TEST(PforTest, SmallPageRoundTrips) { this->RoundTripPage({10, 20, 30, 40, 50}); }

TYPED_TEST(PforTest, PageOfExactlyOneVectorRoundTrips) {
  using T = TypeParam;
  std::vector<T> values(PforConstants::kPforVectorSize);
  std::iota(values.begin(), values.end(), 0);
  this->RoundTripPage(values);
}

TYPED_TEST(PforTest, PageOfSeveralVectorsRoundTrips) {
  this->RoundTripPage(TestFixture::RandomValues(2560, 0, 1000, /*seed=*/42));
}

TYPED_TEST(PforTest, PageWithOutliersRoundTrips) {
  using T = TypeParam;
  std::vector<T> values(1024, 100);
  values[0] = -999999;
  values[100] = 888888;
  values[500] = 777777;
  values[1023] = -123456;
  this->RoundTripPage(values);
}

TYPED_TEST(PforTest, PageWithAPartialLastVectorRoundTrips) {
  using T = TypeParam;
  auto values = TestFixture::RandomValues(3000, 0, 100000, /*seed=*/123);
  values[0] = std::numeric_limits<T>::max() / 2;
  values[1500] = std::numeric_limits<T>::min() / 2;
  this->RoundTripPage(values);
}

TYPED_TEST(PforTest, SingleElementPageRoundTrips) {
  using T = TypeParam;
  this->RoundTripPage(std::vector<T>{42});
}

TYPED_TEST(PforTest, AllZeroPageHoldsOnlyTheHeaders) {
  using T = TypeParam;
  std::vector<T> values(1024, 0);
  int64_t comp_size = 0;
  this->RoundTripPage(values, &comp_size);
  // bit_width is 0, so the page is header, offset array and vector info only.
  EXPECT_LT(comp_size, 100);
}

TYPED_TEST(PforTest, LargeRandomPageRoundTrips) {
  using T = TypeParam;
  this->RoundTripPage(TestFixture::RandomValues(10000, std::numeric_limits<T>::min(),
                                                std::numeric_limits<T>::max(),
                                                /*seed=*/99));
}

// Covers the zero-frame path (bit_width > 0 with frame_of_reference == 0),
// where decode unpacks without adding a frame. Value 0 sets the minimum, and so
// the frame, to 0; the range needs bit_width > 0; the outliers become
// exceptions patched on that path; and the page has several vectors.
TYPED_TEST(PforTest, PageWithAZeroFrameAndExceptionsRoundTrips) {
  auto values = TestFixture::RandomValues(3000, 0, 500, /*seed=*/2024);
  values[0] = 0;
  values[100] = 1'000'000;
  values[1500] = 999'999;
  values[2999] = 500'000;
  this->RoundTripPage(values);
}

// ----------------------------------------------------------------------
// Encode Argument Validation

TYPED_TEST(PforTest, EncodeZeroValuesWritesABareHeader) {
  using T = TypeParam;
  // An all-null page holds no values, and the reader still has to be able to load
  // a header from it, so zero values encodes to the header and nothing else. The
  // pointer is null because the buffer the values would come from is empty.
  std::vector<uint8_t> compressed(64);
  int64_t comp_size = 64;
  ASSERT_OK(PforWrapper<T>::Encode(nullptr, 0, compressed.data(), &comp_size));
  ASSERT_EQ(PforConstants::kHeaderSize, comp_size);

  ASSERT_OK_AND_ASSIGN(const auto reader,
                       PforWrapper<T>::VectorReader::Open(std::span<const uint8_t>(
                           compressed.data(), static_cast<size_t>(comp_size))));
  ASSERT_EQ(0, reader.num_elements());
  ASSERT_OK(PforWrapper<T>::Decode(compressed.data(), comp_size, 0, nullptr));
}

TYPED_TEST(PforTest, EncodeRejectsNegativeCount) {
  using T = TypeParam;
  std::vector<T> values = {1, 2, 3};
  std::vector<uint8_t> compressed(64);
  int64_t comp_size = 64;
  ASSERT_RAISES(Invalid,
                PforWrapper<T>::Encode(values.data(), -1, compressed.data(), &comp_size));
}

TYPED_TEST(PforTest, EncodeRejectsNullInputWithValuesToEncode) {
  using T = TypeParam;
  std::vector<uint8_t> compressed(64);
  int64_t comp_size = 64;
  ASSERT_RAISES(Invalid,
                PforWrapper<T>::Encode(nullptr, 3, compressed.data(), &comp_size));
}

TYPED_TEST(PforTest, DecodeRejectsNullOutputWithValuesToDecode) {
  using T = TypeParam;
  const std::vector<T> values = {1, 2, 3};
  ASSERT_OK_AND_ASSIGN(int64_t comp_size, PforWrapper<T>::GetMaxCompressedSize(3));
  std::vector<uint8_t> compressed(static_cast<size_t>(comp_size));
  ASSERT_OK(PforWrapper<T>::Encode(values.data(), 3, compressed.data(), &comp_size));
  ASSERT_RAISES(Invalid,
                PforWrapper<T>::Decode(compressed.data(), comp_size, 3, nullptr));
}

// ----------------------------------------------------------------------
// Compression Ratio Test

TYPED_TEST(PforTest, ClusteredDataCompresses) {
  using T = TypeParam;
  auto values = TestFixture::RandomValues(1024, 1000, 1255, /*seed=*/42);
  values[500] = 999999;

  int64_t comp_size = 0;
  this->RoundTripPage(values, &comp_size);

  const size_t plain_size = 1024 * sizeof(T);
  EXPECT_LT(comp_size, static_cast<int64_t>(plain_size / 2));
}

// ----------------------------------------------------------------------
// Corrupt Page Tests
//
// A PFOR page can come from anywhere, so Decode has to reject a header that
// disagrees with the buffer it arrived in rather than trusting it and reading
// or writing out of bounds.

namespace {

// A tight cluster plus one far outlier, so the cost model packs narrow and
// patches the outlier. The outlier is 31 bits out rather than 16: an exception
// costs a position plus a full-width value, so a 16-bit outlier is cheaper to
// pack than to patch once the values are 64 bits wide, and the tests below need
// a vector that has an exception section.
template <typename T>
std::vector<T> ClusterWithOutlier() {
  return {10, 20, 30, 40, 2'000'000'000};
}

}  // namespace

TYPED_TEST(PforTest, VectorReaderReadsTheElementCount) {
  using T = TypeParam;
  std::vector<T> values(2048);
  std::iota(values.begin(), values.end(), 0);
  auto compressed = EncodePage(values);

  ASSERT_OK_AND_ASSIGN(const auto reader, PforWrapper<T>::VectorReader::Open(compressed));
  EXPECT_EQ(reader.num_elements(), static_cast<int32_t>(values.size()));
}

TYPED_TEST(PforTest, VectorReaderRejectsATruncatedHeader) {
  using T = TypeParam;
  const std::vector<T> values = {10, 20, 30, 40, 50};
  auto compressed = EncodePage(values);

  ASSERT_RAISES(Invalid,
                PforWrapper<T>::VectorReader::Open(
                    std::span<const uint8_t>(compressed)
                        .first(static_cast<size_t>(PforConstants::kHeaderSize - 1))));
}

TYPED_TEST(PforTest, CorruptBufferTooSmallForHeader) {
  using T = TypeParam;
  const std::vector<T> values = {10, 20, 30, 40, 50};
  auto compressed = EncodePage(values);

  std::vector<T> decoded(values.size());
  ASSERT_RAISES(Invalid,
                PforWrapper<T>::Decode(compressed.data(), PforConstants::kHeaderSize - 1,
                                       5, decoded.data()));
}

TYPED_TEST(PforTest, CorruptElementCountExceedsOutputCapacity) {
  using T = TypeParam;
  const std::vector<T> values = {10, 20, 30, 40, 50};
  auto compressed = EncodePage(values);

  // num_elements lives at header byte 3.
  StoreLE32(compressed.data() + 3, 6);

  std::vector<T> decoded(values.size());
  ASSERT_RAISES(Invalid, PforWrapper<T>::Decode(compressed.data(), compressed.size(), 5,
                                                decoded.data()));
}

TYPED_TEST(PforTest, CorruptElementCountBelowOutputCapacity) {
  using T = TypeParam;
  const std::vector<T> values = {10, 20, 30, 40, 50};
  auto compressed = EncodePage(values);

  // A count short of the caller's capacity would fill part of the output and
  // leave the rest holding whatever it held before.
  StoreLE32(compressed.data() + 3, 4);

  std::vector<T> decoded(values.size());
  ASSERT_RAISES(Invalid, PforWrapper<T>::Decode(compressed.data(), compressed.size(), 5,
                                                decoded.data()));
}

TYPED_TEST(PforTest, CorruptOffsetArrayTruncated) {
  using T = TypeParam;
  // Four vectors, so the offset array is 16 bytes; hand Decode a buffer with
  // room for only two of them.
  std::vector<T> values(4096);
  std::iota(values.begin(), values.end(), 0);
  auto compressed = EncodePage(values);

  std::vector<T> decoded(values.size());
  ASSERT_RAISES(Invalid,
                PforWrapper<T>::Decode(compressed.data(), PforConstants::kHeaderSize + 8,
                                       4096, decoded.data()));
}

TYPED_TEST(PforTest, CorruptVectorOffsetPastEndOfBuffer) {
  using T = TypeParam;
  std::vector<T> values(2048);
  std::iota(values.begin(), values.end(), 0);
  auto compressed = EncodePage(values);

  // Point the second vector past the end of the buffer.
  StoreLE32(compressed.data() + TestFixture::kFirstVectorOffset,
            static_cast<uint32_t>(compressed.size()));

  std::vector<T> decoded(values.size());
  ASSERT_RAISES(Invalid, PforWrapper<T>::Decode(compressed.data(), compressed.size(),
                                                2048, decoded.data()));
}

TYPED_TEST(PforTest, CorruptFirstVectorOffsetSkipsTheOffsetArray) {
  using T = TypeParam;
  const std::vector<T> values = {10, 20, 30, 40, 50};
  auto compressed = EncodePage(values);

  // One vector, so its data starts right after the four byte offset array.
  StoreLE32(compressed.data() + PforConstants::kHeaderSize, 5);

  std::vector<T> decoded(values.size());
  ASSERT_RAISES(Invalid, PforWrapper<T>::Decode(compressed.data(), compressed.size(), 5,
                                                decoded.data()));
}

TYPED_TEST(PforTest, CorruptVectorOffsetsRunBackwards) {
  using T = TypeParam;
  std::vector<T> values(2048);
  std::iota(values.begin(), values.end(), 0);
  auto compressed = EncodePage(values);

  // Point the second vector at the first one's data. Both offsets are inside the
  // buffer, so only reading them as a chain catches it.
  StoreLE32(compressed.data() + TestFixture::kFirstVectorOffset,
            static_cast<uint32_t>(2 * sizeof(PforConstants::OffsetType)));

  std::vector<T> decoded(values.size());
  ASSERT_RAISES(Invalid, PforWrapper<T>::Decode(compressed.data(), compressed.size(),
                                                2048, decoded.data()));
}

TYPED_TEST(PforTest, CorruptExceptionPositionPastEndOfVector) {
  using T = TypeParam;
  const std::vector<T> values = ClusterWithOutlier<T>();
  auto compressed = EncodePage(values);

  // Locate the stored exception position: the vector info, then the packed
  // residuals at whatever width the cost model chose.
  const int64_t vector_start = TestFixture::kFirstVectorOffset;
  ASSERT_GT(compressed[vector_start + TestFixture::kNumExceptionsOffset], 0);
  const uint8_t bit_width = compressed[vector_start + TestFixture::kBitWidthOffset];
  const int64_t packed_bytes = (5 * bit_width + 7) / 8;
  const int64_t position_offset =
      vector_start + PforVectorInfo<T>::kStoredSize + packed_bytes;

  // Point the exception at index 100 of a five-element vector.
  compressed[position_offset] = 100;
  compressed[position_offset + 1] = 0;

  std::vector<T> decoded(5);
  ASSERT_RAISES(Invalid, PforWrapper<T>::Decode(compressed.data(), compressed.size(), 5,
                                                decoded.data()));
}

// Exceptions are patched in the order they are stored, so positions that do not
// increase still decode.
TYPED_TEST(PforTest, ExceptionPositionsNeedNotIncrease) {
  using T = TypeParam;
  std::vector<T> values(64, 100);
  values[10] = 1'000'000;
  values[50] = 2'000'000;
  auto page = EncodePage(values);

  const int64_t vector_start = TestFixture::kFirstVectorOffset;
  ASSERT_EQ(page[vector_start + TestFixture::kBitWidthOffset], 0);
  ASSERT_EQ(page[vector_start + TestFixture::kNumExceptionsOffset], 2);
  const int64_t positions = vector_start + PforVectorInfo<T>::kStoredSize;
  const int64_t exception_values = positions + 2 * sizeof(PforConstants::PositionType);
  std::swap_ranges(page.begin() + positions, page.begin() + positions + 2,
                   page.begin() + positions + 2);
  std::swap_ranges(page.begin() + exception_values,
                   page.begin() + exception_values + sizeof(T),
                   page.begin() + exception_values + sizeof(T));

  std::vector<T> decoded(values.size());
  ASSERT_OK(PforWrapper<T>::Decode(page.data(), static_cast<int64_t>(page.size()),
                                   static_cast<int32_t>(values.size()), decoded.data()));
  ASSERT_EQ(values, decoded);
}

TYPED_TEST(PforTest, CorruptExceptionCountExceedsVectorLength) {
  using T = TypeParam;
  const std::vector<T> values = ClusterWithOutlier<T>();
  auto compressed = EncodePage(values);

  const int64_t vector_start = TestFixture::kFirstVectorOffset;
  compressed[vector_start + TestFixture::kNumExceptionsOffset] = 6;
  compressed[vector_start + TestFixture::kNumExceptionsOffset + 1] = 0;

  std::vector<T> decoded(5);
  ASSERT_RAISES(Invalid, PforWrapper<T>::Decode(compressed.data(), compressed.size(), 5,
                                                decoded.data()));
}

TYPED_TEST(PforTest, CorruptExceptionDataTruncated) {
  using T = TypeParam;
  const std::vector<T> values = ClusterWithOutlier<T>();
  auto compressed = EncodePage(values);

  // Drop the trailing exception value, leaving its position behind.
  ASSERT_GT(
      compressed[TestFixture::kFirstVectorOffset + TestFixture::kNumExceptionsOffset], 0);
  std::vector<T> decoded(5);
  ASSERT_RAISES(
      Invalid, PforWrapper<T>::Decode(compressed.data(),
                                      static_cast<int64_t>(compressed.size() - sizeof(T)),
                                      5, decoded.data()));
}

// ----------------------------------------------------------------------
// Output sizing

TYPED_TEST(PforTest, MaxCompressedSizeRejectsInvalidArguments) {
  using T = TypeParam;
  ASSERT_RAISES(Invalid, PforWrapper<T>::GetMaxCompressedSize(-1));
  // A zero vector_size would divide by zero on the way to the answer.
  for (const int32_t vector_size : {0, 3, 1000, PforConstants::kMaxVectorSize * 2}) {
    SCOPED_TRACE("vector_size=" + std::to_string(vector_size));
    ASSERT_RAISES(Invalid, PforWrapper<T>::GetMaxCompressedSize(1024, vector_size));
    std::vector<T> values(16, 0);
    int64_t comp_size = 1 << 20;
    std::vector<uint8_t> compressed(comp_size);
    ASSERT_RAISES(Invalid, PforWrapper<T>::Encode(values.data(), 16, vector_size,
                                                  compressed.data(), &comp_size));
  }
}

TYPED_TEST(PforTest, EncodeRejectsUndersizedOutputBuffer) {
  using T = TypeParam;
  std::vector<T> values(1024);
  std::iota(values.begin(), values.end(), 0);
  ASSERT_OK_AND_ASSIGN(const int64_t max_size,
                       PforWrapper<T>::GetMaxCompressedSize(1024));

  std::vector<uint8_t> compressed(max_size);
  int64_t comp_size = max_size - 1;
  ASSERT_RAISES(Invalid, PforWrapper<T>::Encode(values.data(), 1024, compressed.data(),
                                                &comp_size));
}

// A page that may pass the range of its u32 vector offsets is refused before
// any value is read.
TYPED_TEST(PforTest, EncodeRejectsAPageBeyondTheOffsetRange) {
  using T = TypeParam;
  const std::vector<T> values(1);
  std::vector<uint8_t> out(64);
  int64_t size = static_cast<int64_t>(out.size());
  ASSERT_RAISES(Invalid,
                PforWrapper<T>::Encode(values.data(), std::numeric_limits<int32_t>::max(),
                                       out.data(), &size));
}

TYPED_TEST(PforTest, SerializeVectorRejectsUndersizedDestination) {
  using T = TypeParam;
  std::vector<T> values(64);
  std::iota(values.begin(), values.end(), 0);
  const auto encoded = PforCompression<T>::EncodeVector(values.data(), 64);
  const int64_t needed = PforCompression<T>::SerializedVectorSize(encoded, 64);

  std::vector<uint8_t> buffer(needed);
  ASSERT_OK_AND_ASSIGN(const int64_t written,
                       PforCompression<T>::SerializeVector(encoded, 64, buffer));
  ASSERT_EQ(needed, written);
  ASSERT_RAISES(Invalid, PforCompression<T>::SerializeVector(
                             encoded, 64, std::span<uint8_t>(buffer).subspan(1)));
}

// SerializedVectorSize is derived from the vector info, while the copy that
// follows it takes its lengths from the sections, so a vector whose info and
// sections disagree has to be refused rather than written past the size the
// caller reserved.
TYPED_TEST(PforTest, SerializeVectorRejectsInfoInconsistentWithSections) {
  using T = TypeParam;
  std::vector<T> values(64);
  std::iota(values.begin(), values.end(), 0);
  const auto encoded = PforCompression<T>::EncodeVector(values.data(), 64);
  std::vector<uint8_t> buffer(PforCompression<T>::SerializedVectorSize(encoded, 64) + 64);

  {
    // A bit width that does not account for the packed bytes present.
    auto corrupted = encoded;
    corrupted.mutable_info() =
        PforVectorInfo<T>(encoded.info().frame_of_reference(),
                          static_cast<uint8_t>(encoded.info().bit_width() + 1),
                          encoded.info().num_exceptions());
    ASSERT_RAISES(Invalid, PforCompression<T>::SerializeVector(corrupted, 64, buffer));
  }
  {
    // An exception count with no exception sections behind it.
    auto corrupted = encoded;
    corrupted.mutable_info() = PforVectorInfo<T>(encoded.info().frame_of_reference(),
                                                 encoded.info().bit_width(), 1);
    ASSERT_RAISES(Invalid, PforCompression<T>::SerializeVector(corrupted, 64, buffer));
  }
}

// GetMaxCompressedSize is what the encoder allocates, and it is derived from the
// cost model rather than from a worst case that assumes every value is an
// exception, so inputs that push the model in different directions all have to
// land inside it.
TYPED_TEST(PforTest, MaxCompressedSizeBoundHoldsForAdversarialInputs) {
  using T = TypeParam;
  constexpr int32_t kNumValues = 3000;
  std::mt19937 rng(7);
  std::uniform_int_distribution<T> full_range(std::numeric_limits<T>::min(),
                                              std::numeric_limits<T>::max());

  std::vector<std::vector<T>> inputs;
  // Incompressible: every residual needs the full width, so the model picks it.
  inputs.emplace_back(kNumValues);
  for (auto& v : inputs.back()) v = full_range(rng);
  // A narrow cluster with a scatter of far-away values, which is the case that
  // trades bit width against exception count.
  inputs.emplace_back(kNumValues, 1000);
  for (int32_t i = 0; i < kNumValues; i += 3) {
    inputs.back()[i] = full_range(rng);
  }
  // Alternating extremes, so the frame of reference cannot help.
  inputs.emplace_back(kNumValues);
  for (int32_t i = 0; i < kNumValues; ++i) {
    inputs.back()[i] =
        (i % 2 == 0) ? std::numeric_limits<T>::min() : std::numeric_limits<T>::max();
  }

  for (size_t i = 0; i < inputs.size(); ++i) {
    SCOPED_TRACE("input " + std::to_string(i));
    this->RoundTripPage(inputs[i]);
  }
}

}  // namespace arrow::util::pfor
