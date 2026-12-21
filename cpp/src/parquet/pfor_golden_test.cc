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

// Byte-level checks of the PFOR encoder and decoder against the pages in
// parquet-testing's data/pfor directory. A page must decode to its values
// through the Parquet decoder, and the encoder, configured the way the page was
// written, must reproduce it exactly. Pages in a form this build does not write
// must still decode, and a page in a packing mode it does not know must be
// rejected.

#include <cstdint>
#include <cstring>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "arrow/testing/gtest_util.h"
#include "arrow/util/endian.h"
#include "arrow/util/pfor/pfor_wrapper_internal.h"
#include "arrow/util/ubsan.h"
#include "parquet/encoding.h"
#include "parquet/exception.h"
#include "parquet/schema.h"
#include "parquet/test_util.h"

namespace parquet::test {

namespace {

using ::arrow::util::pfor::PforWrapper;

constexpr const char* kColumns[] = {"sorted_smooth",     "sorted_spikes",
                                    "random_walk",       "sawtooth",
                                    "timestamps_jitter", "constant",
                                    "constant_step",     "descending",
                                    "random_full",       "cluster_low_outliers"};

std::vector<uint8_t> ReadFile(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  if (!in) {
    throw ParquetTestException("cannot open " + path);
  }
  return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

template <typename DType>
std::string Prefix(const std::string& column) {
  const char* width = sizeof(typename DType::c_type) == 8 ? ".i64" : "";
  return get_data_file("pfor/" + column + width);
}

template <typename DType>
std::vector<typename DType::c_type> ReadValues(const std::string& column) {
  using T = typename DType::c_type;
  const std::vector<uint8_t> bytes = ReadFile(Prefix<DType>(column) + ".values");
  std::vector<T> values(bytes.size() / sizeof(T));
  for (size_t i = 0; i < values.size(); ++i) {
    values[i] = ::arrow::bit_util::FromLittleEndian(
        ::arrow::util::SafeLoadAs<T>(bytes.data() + i * sizeof(T)));
  }
  return values;
}

template <typename DType>
std::unique_ptr<ColumnDescriptor> Descriptor() {
  static const auto node =
      schema::PrimitiveNode::Make("v", Repetition::REQUIRED, DType::type_num);
  return std::make_unique<ColumnDescriptor>(node, 0, 0);
}

// Decode one page through the Parquet decoder and compare with the values.
template <typename DType>
void CheckDecodes(const std::string& column, const std::string& family) {
  using T = typename DType::c_type;
  SCOPED_TRACE(column + "." + family);
  const std::vector<T> values = ReadValues<DType>(column);
  const std::vector<uint8_t> page =
      ReadFile(Prefix<DType>(column) + "." + family + ".page");
  const auto descr = Descriptor<DType>();
  auto decoder = MakeTypedDecoder<DType>(Encoding::PFOR, descr.get());
  decoder->SetData(static_cast<int>(values.size()), page.data(),
                   static_cast<int>(page.size()));
  std::vector<T> decoded(values.size());
  ASSERT_EQ(decoder->Decode(decoded.data(), static_cast<int>(decoded.size())),
            static_cast<int>(values.size()));
  ASSERT_EQ(decoded, values);
}

// One way the encoder can be configured, and the page family it writes.
struct Family {
  const char* name;
  bool delta_enabled;
  bool force_delta;
};

constexpr Family kFamilies[] = {
    {"raw", false, false},
    {"auto", true, false},
    {"seq", true, true},
};

::arrow::util::pfor::PforEncodeOptions OptionsFor(const Family& family) {
  ::arrow::util::pfor::PforEncodeOptions options;
  options.delta_enabled = family.delta_enabled;
  options.force_delta = family.force_delta;
  return options;
}

// Encode the values the way the page was written and compare the bytes.
template <typename DType>
void CheckEncodes(const std::string& column, const Family& family) {
  using T = typename DType::c_type;
  SCOPED_TRACE(column + "." + family.name);
  const std::vector<T> values = ReadValues<DType>(column);
  const std::vector<uint8_t> page =
      ReadFile(Prefix<DType>(column) + "." + family.name + ".page");
  const auto n = static_cast<int32_t>(values.size());
  ASSERT_OK_AND_ASSIGN(int64_t size, PforWrapper<T>::GetMaxCompressedSize(n));
  std::vector<uint8_t> encoded(static_cast<size_t>(size));
  ASSERT_OK(PforWrapper<T>::Encode(values.data(), n, encoded.data(), &size,
                                   OptionsFor(family)));
  encoded.resize(static_cast<size_t>(size));
  ASSERT_EQ(encoded, page);
}

}  // namespace

// A parquet-testing checkout from before the PFOR pages has no data/pfor
// directory, and its tests are skipped rather than failed.
template <typename DType>
class TestPforGoldenPages : public ::testing::Test {
 protected:
  void SetUp() override {
    if (!std::ifstream(get_data_file("pfor/constant.values"))) {
      GTEST_SKIP() << "no PFOR golden pages in " << get_data_dir() << "/pfor";
    }
  }
};

using PforGoldenTypes = ::testing::Types<Int32Type, Int64Type>;
TYPED_TEST_SUITE(TestPforGoldenPages, PforGoldenTypes);

TYPED_TEST(TestPforGoldenPages, GoldenPagesRoundTripByteForByte) {
  for (const char* column : kColumns) {
    for (const Family& family : kFamilies) {
      CheckDecodes<TypeParam>(column, family.name);
      CheckEncodes<TypeParam>(column, family);
    }
  }
}

// Pages written with the minimum as the frame of reference, and without the
// delta mode, read the same way.
TYPED_TEST(TestPforGoldenPages, MinimumFramePagesDecode) {
  for (const char* column : kColumns) {
    CheckDecodes<TypeParam>(column, "plain");
  }
}

// Byte 0 of a page is its packing mode, and a reader must refuse a mode it does
// not know rather than read the vectors as some other layout.
TYPED_TEST(TestPforGoldenPages, PageWithAnUnknownPackingModeIsRejected) {
  using T = typename TypeParam::c_type;
  std::vector<uint8_t> page = ReadFile(Prefix<TypeParam>("random_walk") + ".plain.page");
  const auto n = static_cast<int32_t>(ReadValues<TypeParam>("random_walk").size());
  page[0] = 2;
  std::vector<T> decoded(n);
  ASSERT_RAISES(Invalid,
                PforWrapper<T>::Decode(page.data(), static_cast<int64_t>(page.size()), n,
                                       decoded.data()));
}

}  // namespace parquet::test
