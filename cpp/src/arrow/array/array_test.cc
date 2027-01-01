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

#include <gmock/gmock-matchers.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <future>
#include <limits>
#include <memory>
#include <numeric>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "arrow/array/array_base.h"
#include "arrow/array/builder_run_end.h"
#include "arrow/array/concatenate.h"
#include "arrow/array/data.h"
#include "arrow/array/util.h"
#include "arrow/buffer.h"
#include "arrow/compare.h"
#include "arrow/result.h"
#include "arrow/scalar.h"
#include "arrow/status.h"
#include "arrow/testing/builder.h"
#include "arrow/testing/extension_type.h"
#include "arrow/testing/gtest_compat.h"
#include "arrow/testing/gtest_util.h"
#include "arrow/testing/random.h"
#include "arrow/testing/util.h"
#include "arrow/type.h"
#include "arrow/type_traits.h"
#include "arrow/util/bit_util.h"
#include "arrow/util/bitmap_builders.h"
#include "arrow/util/checked_cast.h"
#include "arrow/util/key_value_metadata.h"
#include "arrow/util/macros.h"

// This file is compiled together with array-*-test.cc into a single
// executable array-test.
// If you want to add a test, please consider adding it to one of the more
// specific test modules.

namespace arrow {

using internal::checked_cast;
using internal::checked_pointer_cast;

class TestArray : public ::testing::Test {
 public:
  void SetUp() { pool_ = default_memory_pool(); }

 protected:
  MemoryPool* pool_;
};

void CheckDictionaryNullCount(const std::shared_ptr<DataType>& dict_type,
                              const std::string& input_dictionary_json,
                              const std::string& input_index_json,
                              const int64_t& expected_null_count,
                              const int64_t& expected_logical_null_count,
                              bool expected_may_have_nulls,
                              bool expected_may_have_logical_nulls) {
  std::shared_ptr<arrow::Array> arr =
      DictArrayFromJSON(dict_type, input_index_json, input_dictionary_json);

  ASSERT_EQ(arr->null_count(), expected_null_count);
  ASSERT_EQ(arr->ComputeLogicalNullCount(), expected_logical_null_count);
  ASSERT_EQ(arr->data()->MayHaveNulls(), expected_may_have_nulls);
  ASSERT_EQ(arr->data()->MayHaveLogicalNulls(), expected_may_have_logical_nulls);
}

TEST_F(TestArray, TestNullCount) {
  // These are placeholders
  auto data = std::make_shared<Buffer>(nullptr, 0);
  auto null_bitmap = std::make_shared<Buffer>(nullptr, 0);

  std::shared_ptr<Int32Array> arr(new Int32Array(100, data, null_bitmap, 10));
  ASSERT_EQ(10, arr->ComputeLogicalNullCount());
  ASSERT_EQ(10, arr->null_count());
  ASSERT_TRUE(arr->data()->MayHaveNulls());
  ASSERT_TRUE(arr->data()->MayHaveLogicalNulls());

  std::shared_ptr<Int32Array> arr_no_nulls(new Int32Array(100, data));
  ASSERT_EQ(0, arr_no_nulls->ComputeLogicalNullCount());
  ASSERT_EQ(0, arr_no_nulls->null_count());
  ASSERT_FALSE(arr_no_nulls->data()->MayHaveNulls());
  ASSERT_FALSE(arr_no_nulls->data()->MayHaveLogicalNulls());

  std::shared_ptr<Int32Array> arr_default_null_count(
      new Int32Array(100, data, null_bitmap));
  ASSERT_EQ(kUnknownNullCount, arr_default_null_count->data()->null_count);
  ASSERT_TRUE(arr_default_null_count->data()->MayHaveNulls());
  ASSERT_TRUE(arr_default_null_count->data()->MayHaveLogicalNulls());

  RunEndEncodedBuilder ree_builder(pool_, std::make_shared<Int32Builder>(pool_),
                                   std::make_shared<Int32Builder>(pool_),
                                   run_end_encoded(int32(), int32()));
  ASSERT_OK(ree_builder.AppendScalar(*MakeScalar<int32_t>(2), 2));
  ASSERT_OK(ree_builder.AppendNull());
  ASSERT_OK(ree_builder.AppendScalar(*MakeScalar<int32_t>(4), 3));
  ASSERT_OK(ree_builder.AppendNulls(2));
  ASSERT_OK(ree_builder.AppendScalar(*MakeScalar<int32_t>(8), 5));
  ASSERT_OK(ree_builder.AppendNulls(7));
  ASSERT_OK_AND_ASSIGN(auto ree, ree_builder.Finish());

  ASSERT_EQ(0, ree->null_count());
  ASSERT_EQ(10, ree->ComputeLogicalNullCount());
  ASSERT_FALSE(ree->data()->MayHaveNulls());
  ASSERT_TRUE(ree->data()->MayHaveLogicalNulls());

  ASSERT_OK(ree_builder.AppendScalar(*MakeScalar<int32_t>(2), 2));
  ASSERT_OK(ree_builder.AppendScalar(*MakeScalar<int32_t>(4), 3));
  ASSERT_OK(ree_builder.AppendScalar(*MakeScalar<int32_t>(8), 5));
  ASSERT_OK_AND_ASSIGN(auto ree_no_nulls, ree_builder.Finish());
  ASSERT_EQ(0, ree_no_nulls->null_count());
  ASSERT_EQ(0, ree_no_nulls->ComputeLogicalNullCount());
  ASSERT_FALSE(ree_no_nulls->data()->MayHaveNulls());
  ASSERT_FALSE(ree_no_nulls->data()->MayHaveLogicalNulls());

  // Dictionary type
  std::shared_ptr<arrow::DataType> type;
  std::shared_ptr<arrow::DataType> dict_type;

  for (const auto& index_type : all_dictionary_index_types()) {
    ARROW_SCOPED_TRACE("index_type = ", index_type->ToString());

    type = boolean();
    dict_type = dictionary(index_type, type);
    // no null value
    CheckDictionaryNullCount(dict_type, "[]", "[]", 0, 0, false, false);
    CheckDictionaryNullCount(dict_type, "[true, false]", "[0, 1, 0]", 0, 0, false, false);

    // only indices contain null value
    CheckDictionaryNullCount(dict_type, "[true, false]", "[null, 0, 1]", 1, 1, true,
                             true);
    CheckDictionaryNullCount(dict_type, "[true, false]", "[null, null]", 2, 2, true,
                             true);

    // only dictionary contains null value
    CheckDictionaryNullCount(dict_type, "[null, true]", "[]", 0, 0, false, true);
    CheckDictionaryNullCount(dict_type, "[null, true, false]", "[0, 1, 0]", 0, 2, false,
                             true);

    // both indices and dictionary contain null value
    CheckDictionaryNullCount(dict_type, "[null, true, false]", "[0, 1, 0, null]", 1, 3,
                             true, true);
    CheckDictionaryNullCount(dict_type, "[null, true, null, false]", "[null, 1, 0, 2, 3]",
                             1, 3, true, true);

    // null-typed dictionary, without a validity bitmap
    CheckDictionaryNullCount(dictionary(index_type, null()), "[null]", "[0, null, 0]", 1,
                             3, true, true);
  }
}

TEST_F(TestArray, TestSlicePreservesAllNullCount) {
  // These are placeholders
  auto data = std::make_shared<Buffer>(nullptr, 0);
  auto null_bitmap = std::make_shared<Buffer>(nullptr, 0);

  Int32Array arr(/*length=*/100, data, null_bitmap,
                 /*null_count*/ 100);
  EXPECT_EQ(arr.Slice(1, 99)->data()->null_count, arr.Slice(1, 99)->length());

  // Dictionary type
  std::shared_ptr<arrow::DataType> dict_type = dictionary(int64(), boolean());
  std::shared_ptr<arrow::Array> dict_arr =
      DictArrayFromJSON(dict_type, /*indices=*/"[null, 0, 0, 0, 0, 0, 1, 2, 0, 0]",
                        /*dictionary=*/"[null, true, false]");
  ASSERT_EQ(dict_arr->null_count(), 1);
  ASSERT_EQ(dict_arr->ComputeLogicalNullCount(), 8);
  ASSERT_EQ(dict_arr->Slice(2, 8)->null_count(), 0);
  ASSERT_EQ(dict_arr->Slice(2, 8)->ComputeLogicalNullCount(), 6);
}

TEST_F(TestArray, TestLength) {
  // Placeholder buffer
  auto data = std::make_shared<Buffer>(nullptr, 0);

  std::unique_ptr<Int32Array> arr(new Int32Array(100, data));
  ASSERT_EQ(arr->length(), 100);
}

TEST_F(TestArray, TestNullToString) {
  // Invalid NULL buffer
  auto data = std::make_shared<Buffer>(nullptr, 400);

  std::unique_ptr<Int32Array> arr(new Int32Array(100, data));
  ASSERT_EQ(arr->ToString(),
            "<Invalid array: Missing values buffer in non-empty fixed-width array>");
}

TEST_F(TestArray, TestSliceSafe) {
  std::vector<int32_t> original_data{1, 2, 3, 4, 5, 6, 7};
  auto arr = std::make_shared<Int32Array>(7, Buffer::Wrap(original_data));

  auto check_data = [](const Array& arr, const std::vector<int32_t>& expected) {
    ASSERT_EQ(arr.length(), static_cast<int64_t>(expected.size()));
    const int32_t* data = arr.data()->GetValues<int32_t>(1);
    for (int64_t i = 0; i < arr.length(); ++i) {
      ASSERT_EQ(data[i], expected[i]);
    }
  };

  check_data(*arr, {1, 2, 3, 4, 5, 6, 7});

  ASSERT_OK_AND_ASSIGN(auto sliced, arr->SliceSafe(0, 0));
  check_data(*sliced, {});

  ASSERT_OK_AND_ASSIGN(sliced, arr->SliceSafe(0, 7));
  check_data(*sliced, original_data);

  ASSERT_OK_AND_ASSIGN(sliced, arr->SliceSafe(3, 4));
  check_data(*sliced, {4, 5, 6, 7});

  ASSERT_OK_AND_ASSIGN(sliced, arr->SliceSafe(0, 7));
  check_data(*sliced, {1, 2, 3, 4, 5, 6, 7});

  ASSERT_OK_AND_ASSIGN(sliced, arr->SliceSafe(7, 0));
  check_data(*sliced, {});

  ASSERT_RAISES(IndexError, arr->SliceSafe(8, 0));
  ASSERT_RAISES(IndexError, arr->SliceSafe(0, 8));
  ASSERT_RAISES(IndexError, arr->SliceSafe(-1, 0));
  ASSERT_RAISES(IndexError, arr->SliceSafe(0, -1));
  ASSERT_RAISES(IndexError, arr->SliceSafe(6, 2));
  ASSERT_RAISES(IndexError, arr->SliceSafe(6, std::numeric_limits<int64_t>::max() - 5));

  ASSERT_OK_AND_ASSIGN(sliced, arr->SliceSafe(0));
  check_data(*sliced, original_data);

  ASSERT_OK_AND_ASSIGN(sliced, arr->SliceSafe(3));
  check_data(*sliced, {4, 5, 6, 7});

  ASSERT_OK_AND_ASSIGN(sliced, arr->SliceSafe(7));
  check_data(*sliced, {});

  ASSERT_RAISES(IndexError, arr->SliceSafe(8));
  ASSERT_RAISES(IndexError, arr->SliceSafe(-1));
}

Status MakeArrayFromValidBytes(const std::vector<uint8_t>& v, MemoryPool* pool,
                               std::shared_ptr<Array>* out) {
  int64_t null_count = v.size() - std::accumulate(v.begin(), v.end(), 0);

  ARROW_ASSIGN_OR_RAISE(auto null_buf, internal::BytesToBits(v));

  TypedBufferBuilder<int32_t> value_builder(pool);
  for (size_t i = 0; i < v.size(); ++i) {
    RETURN_NOT_OK(value_builder.Append(0));
  }

  std::shared_ptr<Buffer> values;
  RETURN_NOT_OK(value_builder.Finish(&values));
  *out = std::make_shared<Int32Array>(v.size(), values, null_buf, null_count);
  return Status::OK();
}

TEST_F(TestArray, TestEquality) {
  std::shared_ptr<Array> array, equal_array, unequal_array;

  ASSERT_OK(MakeArrayFromValidBytes({1, 0, 1, 1, 0, 1, 0, 0}, pool_, &array));
  ASSERT_OK(MakeArrayFromValidBytes({1, 0, 1, 1, 0, 1, 0, 0}, pool_, &equal_array));
  ASSERT_OK(MakeArrayFromValidBytes({1, 1, 1, 1, 0, 1, 0, 0}, pool_, &unequal_array));

  EXPECT_TRUE(array->Equals(array));
  EXPECT_TRUE(array->Equals(equal_array));
  EXPECT_TRUE(equal_array->Equals(array));
  EXPECT_FALSE(equal_array->Equals(unequal_array));
  EXPECT_FALSE(unequal_array->Equals(equal_array));
  EXPECT_TRUE(array->RangeEquals(4, 8, 4, unequal_array));
  EXPECT_FALSE(array->RangeEquals(0, 4, 0, unequal_array));
  EXPECT_FALSE(array->RangeEquals(0, 8, 0, unequal_array));
  EXPECT_FALSE(array->RangeEquals(1, 2, 1, unequal_array));

  auto timestamp_ns_array = std::make_shared<NumericArray<TimestampType>>(
      timestamp(TimeUnit::NANO), array->length(), array->data()->buffers[1],
      array->data()->buffers[0], array->null_count());
  auto timestamp_us_array = std::make_shared<NumericArray<TimestampType>>(
      timestamp(TimeUnit::MICRO), array->length(), array->data()->buffers[1],
      array->data()->buffers[0], array->null_count());
  ASSERT_FALSE(array->Equals(timestamp_ns_array));
  // ARROW-2567: Ensure that not only the type id but also the type equality
  // itself is checked.
  ASSERT_FALSE(timestamp_us_array->Equals(timestamp_ns_array));
  ASSERT_TRUE(timestamp_us_array->RangeEquals(0, 1, 0, timestamp_us_array));
  ASSERT_FALSE(timestamp_us_array->RangeEquals(0, 1, 0, timestamp_ns_array));
}

TEST_F(TestArray, TestNullArrayEquality) {
  auto array_1 = std::make_shared<NullArray>(10);
  auto array_2 = std::make_shared<NullArray>(10);
  auto array_3 = std::make_shared<NullArray>(20);

  EXPECT_TRUE(array_1->Equals(array_1));
  EXPECT_TRUE(array_1->Equals(array_2));
  EXPECT_FALSE(array_1->Equals(array_3));
}

TEST_F(TestArray, SliceRecomputeNullCount) {
  std::vector<uint8_t> valid_bytes = {1, 0, 1, 1, 0, 1, 0, 0, 0};

  std::shared_ptr<Array> array;
  ASSERT_OK(MakeArrayFromValidBytes(valid_bytes, pool_, &array));

  ASSERT_EQ(5, array->null_count());

  auto slice = array->Slice(1, 4);
  ASSERT_EQ(2, slice->null_count());

  slice = array->Slice(4);
  ASSERT_EQ(4, slice->null_count());

  auto slice2 = slice->Slice(0);
  ASSERT_EQ(4, slice2->null_count());

  slice = array->Slice(0);
  ASSERT_EQ(5, slice->null_count());

  // No bitmap, compute 0
  const int kBufferSize = 64;
  ASSERT_OK_AND_ASSIGN(auto data, AllocateBuffer(kBufferSize, pool_));
  memset(data->mutable_data(), 0, kBufferSize);

  auto arr = std::make_shared<Int32Array>(16, std::move(data), nullptr, -1);
  ASSERT_EQ(0, arr->null_count());
}

TEST_F(TestArray, NullArraySliceNullCount) {
  auto null_arr = std::make_shared<NullArray>(10);
  auto null_arr_sliced = null_arr->Slice(3, 6);

  // The internal null count is 6, does not require recomputation
  ASSERT_EQ(6, null_arr_sliced->data()->null_count);

  ASSERT_EQ(6, null_arr_sliced->null_count());
}

TEST_F(TestArray, TestIsNullIsValid) {
  // clang-format off
  std::vector<uint8_t> null_bitmap = {1, 0, 1, 1, 0, 1, 0, 0,
                                      1, 0, 1, 1, 0, 1, 0, 0,
                                      1, 0, 1, 1, 0, 1, 0, 0,
                                      1, 0, 1, 1, 0, 1, 0, 0,
                                      1, 0, 0, 1};
  // clang-format on
  int64_t null_count = 0;
  for (uint8_t x : null_bitmap) {
    if (x == 0) {
      ++null_count;
    }
  }

  ASSERT_OK_AND_ASSIGN(auto null_buf, internal::BytesToBits(null_bitmap));

  std::unique_ptr<Array> arr;
  arr.reset(new Int32Array(null_bitmap.size(), nullptr, null_buf, null_count));

  ASSERT_EQ(null_count, arr->null_count());
  ASSERT_EQ(5, null_buf->size());

  ASSERT_TRUE(arr->null_bitmap()->Equals(*null_buf.get()));

  for (size_t i = 0; i < null_bitmap.size(); ++i) {
    EXPECT_EQ(null_bitmap[i] != 0, !arr->IsNull(i)) << i;
    EXPECT_EQ(null_bitmap[i] != 0, arr->IsValid(i)) << i;
  }
}

TEST_F(TestArray, TestIsNullIsValidNoNulls) {
  const int64_t size = 10;

  std::unique_ptr<Array> arr;
  arr.reset(new Int32Array(size, nullptr, nullptr, 0));

  for (size_t i = 0; i < size; ++i) {
    EXPECT_TRUE(arr->IsValid(i));
    EXPECT_FALSE(arr->IsNull(i));
  }
}

TEST_F(TestArray, BuildLargeInMemoryArray) {
#ifdef NDEBUG
  const int64_t length = static_cast<int64_t>(std::numeric_limits<int32_t>::max()) + 1;
#elif !defined(ARROW_VALGRIND)
  // use a smaller size since the insert function isn't optimized properly on debug and
  // the test takes a long time to complete
  const int64_t length = 2 << 24;
#else
  // use an even smaller size with valgrind
  const int64_t length = 2 << 20;
#endif

  BooleanBuilder builder;
  std::vector<bool> zeros(length);
  ASSERT_OK(builder.AppendValues(zeros));

  std::shared_ptr<Array> result;
  FinishAndCheckPadding(&builder, &result);

  ASSERT_EQ(length, result->length());
}

static std::vector<std::shared_ptr<DataType>> TestArrayUtilitiesAgainstTheseTypes() {
  FieldVector union_fields1({field("a", utf8()), field("b", int32())});
  FieldVector union_fields2({field("a", null()), field("b", list(large_utf8()))});
  std::vector<int8_t> union_type_codes{7, 42};

  return {
      null(),
      boolean(),
      int8(),
      uint16(),
      int32(),
      uint64(),
      float64(),
      binary(),
      large_binary(),
      binary_view(),
      fixed_size_binary(3),
      decimal128(16, 4),
      utf8(),
      large_utf8(),
      utf8_view(),
      list(utf8()),
      list(int64()),  // NOTE: Regression case for ARROW-9071/MakeArrayOfNull
      list(large_utf8()),
      list(list(int64())),
      list(list(large_utf8())),
      large_list(utf8()),
      large_list(large_utf8()),
      large_list(list(large_utf8())),
      fixed_size_list(utf8(), 3),
      fixed_size_list(int64(), 4),
      list_view(utf8()),
      large_list_view(utf8()),
      dictionary(int32(), utf8()),
      struct_({field("a", utf8()), field("b", int32())}),
      sparse_union(union_fields1, union_type_codes),
      sparse_union(union_fields2, union_type_codes),
      dense_union(union_fields1, union_type_codes),
      dense_union(union_fields2, union_type_codes),
      smallint(),             // extension type
      list_extension_type(),  // nested extension type
      run_end_encoded(int16(), utf8()),
  };
}

TEST_F(TestArray, TestMakeArrayOfNull) {
  for (int64_t length : {0, 1, 16, 133}) {
    for (auto type : TestArrayUtilitiesAgainstTheseTypes()) {
      ARROW_SCOPED_TRACE("type = ", type->ToString());
      ASSERT_OK_AND_ASSIGN(auto array, MakeArrayOfNull(type, length));
      ASSERT_EQ(array->type(), type);
      ASSERT_OK(array->ValidateFull());
      ASSERT_EQ(array->length(), length);
      ASSERT_EQ(array->device_type(), DeviceAllocationType::kCPU);
      if (is_union(type->id())) {
        ASSERT_EQ(array->null_count(), 0);
        ASSERT_EQ(array->ComputeLogicalNullCount(), length);
        const auto& union_array = checked_cast<const UnionArray&>(*array);
        for (int i = 0; i < union_array.num_fields(); ++i) {
          ASSERT_EQ(union_array.field(i)->null_count(), union_array.field(i)->length());
        }
      } else if (type->id() == Type::RUN_END_ENCODED) {
        ASSERT_EQ(array->null_count(), 0);
        ASSERT_EQ(array->ComputeLogicalNullCount(), length);
        const auto& ree_array = checked_cast<const RunEndEncodedArray&>(*array);
        ASSERT_EQ(ree_array.values()->null_count(), ree_array.values()->length());
      } else {
        ASSERT_EQ(array->null_count(), length);
        ASSERT_EQ(array->ComputeLogicalNullCount(), length);
      }
      for (int64_t i = 0; i < length; ++i) {
        ASSERT_TRUE(array->IsNull(i));
        ASSERT_FALSE(array->IsValid(i));
      }
    }
  }
}

TEST_F(TestArray, TestMakeArrayOfNullUnion) {
  // Unions need special checking -- the top level null count is 0 (per
  // ARROW-9222) so we check the first child to make sure is contains all nulls
  // and check that the type_ids all point to the first child
  const int64_t union_length = 10;
  auto s_union_ty = sparse_union({field("a", utf8()), field("b", int32())}, {0, 1});
  ASSERT_OK_AND_ASSIGN(auto s_union_nulls, MakeArrayOfNull(s_union_ty, union_length));
  ASSERT_OK(s_union_nulls->ValidateFull());
  ASSERT_EQ(s_union_nulls->null_count(), 0);
  {
    const auto& typed_union = checked_cast<const SparseUnionArray&>(*s_union_nulls);
    ASSERT_EQ(typed_union.field(0)->null_count(), union_length);

    // Check type codes are all 0
    for (int i = 0; i < union_length; ++i) {
      ASSERT_EQ(typed_union.raw_type_codes()[i], 0);
    }
  }

  s_union_ty = sparse_union({field("a", utf8()), field("b", int32())}, {2, 7});
  ASSERT_OK_AND_ASSIGN(s_union_nulls, MakeArrayOfNull(s_union_ty, union_length));
  ASSERT_OK(s_union_nulls->ValidateFull());
  ASSERT_EQ(s_union_nulls->null_count(), 0);
  {
    const auto& typed_union = checked_cast<const SparseUnionArray&>(*s_union_nulls);
    ASSERT_EQ(typed_union.field(0)->null_count(), union_length);

    // Check type codes are all 2
    for (int i = 0; i < union_length; ++i) {
      ASSERT_EQ(typed_union.raw_type_codes()[i], 2);
    }
  }

  auto d_union_ty = dense_union({field("a", utf8()), field("b", int32())}, {0, 1});
  ASSERT_OK_AND_ASSIGN(auto d_union_nulls, MakeArrayOfNull(d_union_ty, union_length));
  ASSERT_OK(d_union_nulls->ValidateFull());
  ASSERT_EQ(d_union_nulls->null_count(), 0);
  {
    const auto& typed_union = checked_cast<const DenseUnionArray&>(*d_union_nulls);

    // Child field has length 1 which is a null element
    ASSERT_EQ(typed_union.field(0)->length(), 1);
    ASSERT_EQ(typed_union.field(0)->null_count(), 1);

    // Check type codes are all 0 and the offsets point to the first element of
    // the first child
    for (int i = 0; i < union_length; ++i) {
      ASSERT_EQ(typed_union.raw_type_codes()[i], 0);
      ASSERT_EQ(typed_union.raw_value_offsets()[i], 0);
    }
  }
}

TEST_F(TestArray, TestValidateNullCount) {
  Int32Builder builder(pool_);
  ASSERT_OK(builder.Append(5));
  ASSERT_OK(builder.Append(42));
  ASSERT_OK(builder.AppendNull());
  ASSERT_OK_AND_ASSIGN(auto array, builder.Finish());

  ArrayData* data = array->data().get();
  data->null_count = kUnknownNullCount;
  ASSERT_OK(array->ValidateFull());
  data->null_count = 1;
  ASSERT_OK(array->ValidateFull());

  // null_count out of bounds
  data->null_count = -2;
  ASSERT_RAISES(Invalid, array->Validate());
  ASSERT_RAISES(Invalid, array->ValidateFull());
  data->null_count = 4;
  ASSERT_RAISES(Invalid, array->Validate());
  ASSERT_RAISES(Invalid, array->ValidateFull());

  // null_count inconsistent with data
  for (const int64_t null_count : {0, 2, 3}) {
    data->null_count = null_count;
    ASSERT_OK(array->Validate());
    ASSERT_RAISES(Invalid, array->ValidateFull());
  }
}

TEST_F(TestArray, TestValidValues) {
  // GH-44541: The value_ should be valid when construct.
  {
    std::vector<int32_t> original_data{1, 2, 3, 4, 5, 6, 7};
    std::shared_ptr<Int32Array> arr =
        std::make_shared<Int32Array>(::arrow::int32(), 7, Buffer::Wrap(original_data));
    for (size_t i = 0; i < original_data.size(); ++i) {
      EXPECT_TRUE(arr->IsValid(i));
      EXPECT_FALSE(arr->IsNull(i));
      EXPECT_EQ(original_data[i], arr->Value(i));
    }
  }
  {
    // Test non parameter free type.
    std::vector<int64_t> original_data{1, 2, 3, 4, 5, 6, 7};
    std::shared_ptr<TimestampArray> arr = std::make_shared<TimestampArray>(
        ::arrow::timestamp(TimeUnit::MICRO), 7, Buffer::Wrap(original_data));
    for (size_t i = 0; i < original_data.size(); ++i) {
      EXPECT_TRUE(arr->IsValid(i));
      EXPECT_FALSE(arr->IsNull(i));
      EXPECT_EQ(original_data[i], arr->Value(i));
    }
  }
}

TEST_F(TestArray, ValidateArrayOffset) {
  // Check that each type's validation routine accounts for the array offset
  // when computing required buffer sizes.
  for (auto type : TestArrayUtilitiesAgainstTheseTypes()) {
    constexpr int64_t kLength = 10;

    // Create an array using MakeArrayOfNull, to have a valid buffer layout.
    ARROW_SCOPED_TRACE("type = ", type->ToString());
    ASSERT_OK_AND_ASSIGN(auto array, MakeArrayOfNull(type, kLength));
    ASSERT_EQ(array->type(), type);
    ASSERT_OK(array->ValidateFull());
    ASSERT_EQ(array->length(), kLength);
    ASSERT_EQ(array->ComputeLogicalNullCount(), kLength);
    ASSERT_EQ(array->offset(), 0);

    // A non-zero offset without a corresponding length decrement should
    // trigger validation failure due to insufficient buffer size(s).
    auto data = array->data()->Copy();
    data->offset = 8;
    array = MakeArray(data);
    if (type->id() == Type::NA) {
      // Null type has neither buffers nor child arrays, so its offset can
      // be anything.
      ASSERT_OK(array->ValidateFull());
    } else {
      ASSERT_RAISES(Invalid, array->ValidateFull());
      // Now size the null bitmap appropriately, in order to exercise
      // type-specific offset checking.
      // (note that MakeArrayOfNull creates a single shared buffer for the entire
      //  array, which makes this part of the test slightly fragile)
      if (internal::may_have_validity_bitmap(type->id())) {
        ASSERT_OK_AND_ASSIGN(data->buffers[0],
                             AllocateEmptyBitmap(data->offset + data->length));
        array = MakeArray(data);
        ASSERT_RAISES(Invalid, array->ValidateFull());
      }
    }

    // Decrementing the length makes the buffer sizes sufficient again.
    data->length = kLength - data->offset;
    if (internal::may_have_validity_bitmap(type->id())) {
      data->null_count = kLength - data->offset;
    }
    array = MakeArray(data);
    ASSERT_OK(array->ValidateFull());
  }
}

void AssertAppendScalar(MemoryPool* pool, const std::shared_ptr<Scalar>& scalar) {
  std::unique_ptr<arrow::ArrayBuilder> builder;
  auto null_scalar = MakeNullScalar(scalar->type);
  ASSERT_OK(MakeBuilderExactIndex(pool, scalar->type, &builder));
  ASSERT_OK(builder->AppendScalar(*scalar));                 // [0] = scalar
  ASSERT_OK(builder->AppendScalar(*scalar));                 // [1] = scalar
  ASSERT_OK(builder->AppendScalar(*null_scalar));            // [2] = NULL
  ASSERT_OK(builder->AppendScalars({scalar, null_scalar}));  // [3, 4] = {scalar, NULL}
  ASSERT_OK(
      builder->AppendScalar(*scalar, /*n_repeats=*/2));  // [5, 6] = {scalar, scalar}
  ASSERT_OK(
      builder->AppendScalar(*null_scalar, /*n_repeats=*/2));  // [7, 8] = {NULL, NULL}

  std::shared_ptr<Array> out;
  FinishAndCheckPadding(builder.get(), &out);
  ASSERT_OK(out->ValidateFull());
  AssertTypeEqual(scalar->type, out->type());
  ASSERT_EQ(out->length(), 9);

  auto out_type_id = out->type()->id();
  const bool can_check_nulls = internal::may_have_validity_bitmap(out_type_id);
  // For a dictionary builder, the output dictionary won't necessarily be the same
  const bool can_check_values = !is_dictionary(out_type_id);

  if (can_check_nulls) {
    ASSERT_EQ(out->null_count(), 4);
  } else {
    ASSERT_EQ(out->null_count(), 0);
  }
  if (scalar->is_valid) {
    ASSERT_EQ(out->ComputeLogicalNullCount(), 4);
  } else {
    ASSERT_EQ(out->ComputeLogicalNullCount(), 9);
  }

  for (const auto index : {0, 1, 3, 5, 6}) {
    ASSERT_NE(out->IsNull(index), scalar->is_valid);
    ASSERT_OK_AND_ASSIGN(auto scalar_i, out->GetScalar(index));
    ASSERT_OK(scalar_i->ValidateFull());
    if (can_check_values) AssertScalarsEqual(*scalar, *scalar_i, /*verbose=*/true);
  }
  for (const auto index : {2, 4, 7, 8}) {
    ASSERT_TRUE(out->IsNull(index));
    ASSERT_OK_AND_ASSIGN(auto scalar_i, out->GetScalar(index));
    ASSERT_OK(scalar_i->ValidateFull());
    AssertScalarsEqual(*null_scalar, *scalar_i, /*verbose=*/true);
  }
}

static ScalarVector GetScalars() {
  auto hello = Buffer::FromString("hello");
  DayTimeIntervalType::DayMilliseconds daytime{1, 100};
  MonthDayNanoIntervalType::MonthDayNanos month_day_nanos{5, 4, 100};

  FieldVector union_fields{field("string", utf8()), field("number", int32()),
                           field("other_number", int32())};
  std::vector<int8_t> union_type_codes{5, 6, 42};

  const auto sparse_union_ty = ::arrow::sparse_union(union_fields, union_type_codes);
  const auto dense_union_ty = ::arrow::dense_union(union_fields, union_type_codes);

  return {
      std::make_shared<BooleanScalar>(false),
      std::make_shared<Int8Scalar>(3),
      std::make_shared<UInt16Scalar>(3),
      std::make_shared<Int32Scalar>(3),
      std::make_shared<UInt64Scalar>(3),
      std::make_shared<DoubleScalar>(3.0),
      std::make_shared<Date32Scalar>(10),
      std::make_shared<Date64Scalar>(864000000),
      std::make_shared<Time32Scalar>(1000, time32(TimeUnit::SECOND)),
      std::make_shared<Time64Scalar>(1111, time64(TimeUnit::MICRO)),
      std::make_shared<TimestampScalar>(1111, timestamp(TimeUnit::MILLI)),
      std::make_shared<MonthIntervalScalar>(1),
      std::make_shared<DayTimeIntervalScalar>(daytime),
      std::make_shared<MonthDayNanoIntervalScalar>(month_day_nanos),
      std::make_shared<DurationScalar>(60, duration(TimeUnit::SECOND)),
      std::make_shared<BinaryScalar>(hello),
      std::make_shared<LargeBinaryScalar>(hello),
      std::make_shared<BinaryViewScalar>(hello),
      std::make_shared<FixedSizeBinaryScalar>(
          hello, fixed_size_binary(static_cast<int32_t>(hello->size()))),
      std::make_shared<Decimal32Scalar>(Decimal32(10), smallest_decimal(7, 4)),
      std::make_shared<Decimal64Scalar>(Decimal64(10), smallest_decimal(12, 4)),
      std::make_shared<Decimal128Scalar>(Decimal128(10), smallest_decimal(20, 4)),
      std::make_shared<Decimal256Scalar>(Decimal256(10), smallest_decimal(76, 38)),
      std::make_shared<StringScalar>(hello),
      std::make_shared<LargeStringScalar>(hello),
      std::make_shared<StringViewScalar>(hello),
      std::make_shared<StringViewScalar>(Buffer::FromString("long string; not inlined")),
      std::make_shared<ListScalar>(ArrayFromJSON(int8(), "[1, 2, 3]")),
      ScalarFromJSON(map(int8(), utf8()), R"([[1, "foo"], [2, "bar"]])"),
      std::make_shared<LargeListScalar>(ArrayFromJSON(int8(), "[1, 1, 2, 2, 3, 3]")),
      std::make_shared<FixedSizeListScalar>(ArrayFromJSON(int8(), "[1, 2, 3, 4]")),
      std::make_shared<ListViewScalar>(ArrayFromJSON(int8(), "[1, 2, 3]")),
      std::make_shared<LargeListViewScalar>(ArrayFromJSON(int8(), "[1, 1, 2, 2, 3, 3]")),
      std::make_shared<StructScalar>(
          ScalarVector{
              std::make_shared<Int32Scalar>(2),
              std::make_shared<Int32Scalar>(6),
          },
          struct_({field("min", int32()), field("max", int32())})),
      // Same values, different union type codes
      SparseUnionScalar::FromValue(std::make_shared<Int32Scalar>(100), 1,
                                   sparse_union_ty),
      SparseUnionScalar::FromValue(std::make_shared<Int32Scalar>(100), 2,
                                   sparse_union_ty),
      SparseUnionScalar::FromValue(MakeNullScalar(int32()), 2, sparse_union_ty),
      std::make_shared<DenseUnionScalar>(std::make_shared<Int32Scalar>(101), 6,
                                         dense_union_ty),
      std::make_shared<DenseUnionScalar>(std::make_shared<Int32Scalar>(101), 42,
                                         dense_union_ty),
      std::make_shared<DenseUnionScalar>(MakeNullScalar(int32()), 42, dense_union_ty),
      DictionaryScalar::Make(ScalarFromJSON(int8(), "1"),
                             ArrayFromJSON(utf8(), R"(["foo", "bar"])")),
      DictionaryScalar::Make(ScalarFromJSON(uint8(), "1"),
                             ArrayFromJSON(utf8(), R"(["foo", "bar"])")),
      std::make_shared<RunEndEncodedScalar>(ScalarFromJSON(int8(), "1"),
                                            run_end_encoded(int16(), int8())),
  };
}

TEST_F(TestArray, TestMakeArrayFromScalar) {
  ASSERT_OK_AND_ASSIGN(auto null_array, MakeArrayFromScalar(NullScalar(), 5));
  ASSERT_OK(null_array->ValidateFull());
  ASSERT_EQ(null_array->length(), 5);
  ASSERT_EQ(null_array->null_count(), 5);

  auto scalars = GetScalars();

  for (int64_t length : {16}) {
    for (auto scalar : scalars) {
      ARROW_SCOPED_TRACE("scalar type: ", scalar->type->ToString());
      ASSERT_OK_AND_ASSIGN(auto array, MakeArrayFromScalar(*scalar, length));
      ASSERT_OK(array->ValidateFull());
      ASSERT_EQ(array->length(), length);
      ASSERT_EQ(array->null_count(), 0);
      ASSERT_EQ(array->device_type(), DeviceAllocationType::kCPU);

      // test case for ARROW-13321
      for (int64_t i : {int64_t{0}, length / 2, length - 1}) {
        ASSERT_OK_AND_ASSIGN(auto s, array->GetScalar(i));
        AssertScalarsEqual(*s, *scalar, /*verbose=*/true);
      }
    }
  }

  for (auto scalar : scalars) {
    ARROW_SCOPED_TRACE("scalar type: ", scalar->type->ToString());
    AssertAppendScalar(pool_, scalar);
  }
}

TEST_F(TestArray, TestMakeArrayFromScalarOffsetOverflow) {
  // Regression test for GH-36388: MakeArrayFromScalar should return an error
  // when the total data size would overflow 32-bit offsets instead of silently
  // producing an invalid array with negative offsets.

  // A single-byte string repeated 2^31 times overflows int32 offsets
  auto scalar = MakeScalar("x");
  int64_t length = static_cast<int64_t>(1) << 31;
  ASSERT_RAISES(Invalid, MakeArrayFromScalar(*scalar, length));

  // A two-byte string repeated just over INT32_MAX/2 times also overflows
  auto scalar2 = MakeScalar("xy");
  int64_t length2 = (static_cast<int64_t>(1) << 30) + 1;
  ASSERT_RAISES(Invalid, MakeArrayFromScalar(*scalar2, length2));

  // Binary type has the same issue
  auto bin_scalar = std::make_shared<BinaryScalar>(Buffer::FromString("abc"));
  int64_t length3 = (static_cast<int64_t>(std::numeric_limits<int32_t>::max()) / 3) + 1;
  ASSERT_RAISES(Invalid, MakeArrayFromScalar(*bin_scalar, length3));

  // Large string type should NOT overflow (uses 64-bit offsets)
  auto large_scalar = std::make_shared<LargeStringScalar>("x");
  // Just verify it doesn't raise for a small count (we can't allocate 2^31 bytes here)
  ASSERT_OK_AND_ASSIGN(auto arr, MakeArrayFromScalar(*large_scalar, 16));
  ASSERT_EQ(arr->length(), 16);

  // A negative length must be rejected outright.
  ASSERT_RAISES(Invalid, MakeArrayFromScalar(*scalar, -1));
}

// These cases require multi-GB allocations to actually exercise the success path at
// the int32 offset boundary (as opposed to the rejection path above, which fails
// before any large buffer is fully populated), so they're gated like other
// large-memory tests in this codebase (see gtest_util.h).
TEST_F(TestArray, LARGE_MEMORY_TEST(MakeArrayFromScalarOffsetBoundary)) {
  // Only the total data size (value size * length) needs to fit in OffsetType, not
  // length on its own: an empty string can be repeated far more than
  // int32_t::max() times, since every offset stays 0. This guards against the
  // false-positive case flagged in https://github.com/apache/arrow/pull/38504
  // (a length-only check would incorrectly reject this).
  auto empty_scalar = std::make_shared<StringScalar>("");
  int64_t empty_length = static_cast<int64_t>(std::numeric_limits<int32_t>::max()) + 1;
  ASSERT_OK_AND_ASSIGN(auto empty_arr, MakeArrayFromScalar(*empty_scalar, empty_length));
  ASSERT_EQ(empty_arr->length(), empty_length);

  // Boundary case that should just work: "aa" repeated int32::max/2 times fits
  // exactly within int32 offsets (avoid false positives at the edge).
  auto scalar3 = MakeScalar("aa");
  int64_t length5 = static_cast<int64_t>(std::numeric_limits<int32_t>::max()) / 2;
  ASSERT_OK_AND_ASSIGN(auto arr3, MakeArrayFromScalar(*scalar3, length5));
  ASSERT_EQ(arr3->length(), length5);
}

TEST_F(TestArray, TestMakeArrayFromScalarSliced) {
  // Regression test for ARROW-13437
  auto scalars = GetScalars();

  for (auto scalar : scalars) {
    SCOPED_TRACE(scalar->type->ToString());
    ASSERT_OK_AND_ASSIGN(auto array, MakeArrayFromScalar(*scalar, 32));
    auto sliced = array->Slice(1, 4);
    ASSERT_EQ(sliced->length(), 4);
    ASSERT_EQ(sliced->null_count(), 0);
    ASSERT_EQ(array->device_type(), DeviceAllocationType::kCPU);
    ARROW_EXPECT_OK(sliced->ValidateFull());
  }
}

TEST_F(TestArray, TestMakeArrayFromDictionaryScalar) {
  auto dictionary = ArrayFromJSON(utf8(), R"(["foo", "bar", "baz"])");
  auto type = std::make_shared<DictionaryType>(int8(), utf8());
  ASSERT_OK_AND_ASSIGN(auto value, MakeScalar(int8(), 1));
  auto scalar = DictionaryScalar({value, dictionary}, type);

  ASSERT_OK_AND_ASSIGN(auto array, MakeArrayFromScalar(scalar, 4));
  ASSERT_OK(array->ValidateFull());
  ASSERT_EQ(array->length(), 4);
  ASSERT_EQ(array->null_count(), 0);
  ASSERT_EQ(array->device_type(), DeviceAllocationType::kCPU);

  for (int i = 0; i < 4; i++) {
    ASSERT_OK_AND_ASSIGN(auto item, array->GetScalar(i));
    ASSERT_TRUE(item->Equals(scalar));
  }
}

TEST_F(TestArray, TestMakeArrayFromMapScalar) {
  auto value =
      ArrayFromJSON(struct_({field("key", utf8(), false), field("value", int8())}),
                    R"([{"key": "a", "value": 1}, {"key": "b", "value": 2}])");
  auto scalar = MapScalar(value);

  ASSERT_OK_AND_ASSIGN(auto array, MakeArrayFromScalar(scalar, 11));
  ASSERT_OK(array->ValidateFull());
  ASSERT_EQ(array->length(), 11);
  ASSERT_EQ(array->null_count(), 0);

  for (int i = 0; i < 11; i++) {
    ASSERT_OK_AND_ASSIGN(auto item, array->GetScalar(i));
    ASSERT_TRUE(item->Equals(scalar));
  }

  AssertAppendScalar(pool_, std::make_shared<MapScalar>(scalar));
}

TEST_F(TestArray, TestMakeArrayFromScalarSmallintExtensionType) {
  auto ext_type = std::make_shared<SmallintType>();
  auto storage_scalar = std::make_shared<Int16Scalar>(42);
  auto ext_scalar = std::make_shared<ExtensionScalar>(storage_scalar, ext_type);

  ASSERT_OK_AND_ASSIGN(auto arr, MakeArrayFromScalar(*ext_scalar, 3));
  ASSERT_EQ(arr->type()->id(), Type::EXTENSION);
  ASSERT_EQ(arr->length(), 3);

  auto ext_arr = std::static_pointer_cast<ExtensionArray>(arr);
  ASSERT_EQ(ext_arr->storage()->type_id(), Type::INT16);
  auto int_arr = std::static_pointer_cast<Int16Array>(ext_arr->storage());
  for (int i = 0; i < 3; ++i) {
    ASSERT_EQ(int_arr->Value(i), 42);
  }
}

void CheckSpanRoundTrip(const Array& array) {
  ArraySpan span;
  span.SetMembers(*array.data());
  std::shared_ptr<Array> array2 = span.ToArray();
  AssertArraysEqual(array, *array2);
}

TEST_F(TestArray, TestMakeEmptyArray) {
  for (auto type : TestArrayUtilitiesAgainstTheseTypes()) {
    ARROW_SCOPED_TRACE("type = ", type->ToString());
    ASSERT_OK_AND_ASSIGN(auto array, MakeEmptyArray(type));
    ASSERT_OK(array->ValidateFull());
    ASSERT_EQ(array->length(), 0);

    CheckSpanRoundTrip(*array);
  }
}

TEST_F(TestArray, TestFillFromScalar) {
  for (auto type : TestArrayUtilitiesAgainstTheseTypes()) {
    ARROW_SCOPED_TRACE("type = ", type->ToString());
    for (auto seed : {0u, 0xdeadbeef, 42u}) {
      ARROW_SCOPED_TRACE("seed = ", seed);

      Field field("", type, /*nullable=*/true,
                  key_value_metadata({{"extension_allow_random_storage", "true"}}));
      auto array = random::GenerateArray(field, 1, seed);

      ASSERT_OK_AND_ASSIGN(auto scalar, array->GetScalar(0));

      ArraySpan span(*scalar);
      auto roundtripped_array = span.ToArray();
      ASSERT_OK(roundtripped_array->ValidateFull());

      AssertArraysEqual(*array, *roundtripped_array);
      ASSERT_OK_AND_ASSIGN(auto roundtripped_scalar, roundtripped_array->GetScalar(0));
      AssertScalarsEqual(*scalar, *roundtripped_scalar);
    }
  }
}

// GH-40069: Data-race when concurrent calling ArraySpan::FillFromScalar of the same
// scalar instance.
TEST_F(TestArray, TestConcurrentFillFromScalar) {
#ifndef ARROW_ENABLE_THREADING
  GTEST_SKIP() << "Test requires threading support";
#endif
  for (auto type : TestArrayUtilitiesAgainstTheseTypes()) {
    ARROW_SCOPED_TRACE("type = ", type->ToString());
    for (auto seed : {0u, 0xdeadbeef, 42u}) {
      ARROW_SCOPED_TRACE("seed = ", seed);

      Field field("", type, /*nullable=*/true,
                  key_value_metadata({{"extension_allow_random_storage", "true"}}));
      auto array = random::GenerateArray(field, 1, seed);

      ASSERT_OK_AND_ASSIGN(auto scalar, array->GetScalar(0));

      // Lambda to create fill an ArraySpan with the scalar and use the ArraySpan a bit.
      auto array_span_from_scalar = [&]() {
        ArraySpan span(*scalar);
        auto roundtripped_array = span.ToArray();
        ASSERT_OK(roundtripped_array->ValidateFull());

        AssertArraysEqual(*array, *roundtripped_array);
        ASSERT_OK_AND_ASSIGN(auto roundtripped_scalar, roundtripped_array->GetScalar(0));
        AssertScalarsEqual(*scalar, *roundtripped_scalar);
      };

      // Two concurrent calls to the lambda are just enough for TSAN to detect a race
      // condition.
      auto fut1 = std::async(std::launch::async, array_span_from_scalar);
      auto fut2 = std::async(std::launch::async, array_span_from_scalar);
      fut1.get();
      fut2.get();
    }
  }
}

TEST_F(TestArray, ExtensionSpanRoundTrip) {
  // Other types are checked in MakeEmptyArray but MakeEmptyArray doesn't
  // work for extension types so we check that here
  ASSERT_OK_AND_ASSIGN(auto array, MakeEmptyArray(dictionary(int8(), utf8())));
  auto ext_array = ExtensionArray(dict_extension_type(), std::move(array));
  CheckSpanRoundTrip(ext_array);
}

TEST_F(TestArray, TestAppendArraySlice) {
  auto scalars = GetScalars();
  ArraySpan span;
  for (const auto& scalar : scalars) {
    ARROW_SCOPED_TRACE(*scalar->type);
    ASSERT_OK_AND_ASSIGN(auto array, MakeArrayFromScalar(*scalar, 16));
    ASSERT_OK_AND_ASSIGN(auto nulls, MakeArrayOfNull(scalar->type, 16));

    std::unique_ptr<arrow::ArrayBuilder> builder;
    ASSERT_OK(MakeBuilder(pool_, scalar->type, &builder));

    span.SetMembers(*array->data());
    ASSERT_OK(builder->AppendArraySlice(span, 0, 4));
    ASSERT_EQ(4, builder->length());
    ASSERT_OK(builder->AppendArraySlice(span, 0, 0));
    ASSERT_EQ(4, builder->length());
    ASSERT_OK(builder->AppendArraySlice(span, 1, 0));
    ASSERT_EQ(4, builder->length());
    ASSERT_OK(builder->AppendArraySlice(span, 1, 4));
    ASSERT_EQ(8, builder->length());

    span.SetMembers(*nulls->data());
    ASSERT_OK(builder->AppendArraySlice(span, 0, 4));
    ASSERT_EQ(12, builder->length());
    const bool has_validity_bitmap =
        internal::may_have_validity_bitmap(scalar->type->id());
    if (has_validity_bitmap) {
      ASSERT_EQ(4, builder->null_count());
    }
    ASSERT_OK(builder->AppendArraySlice(span, 0, 0));
    ASSERT_EQ(12, builder->length());
    if (has_validity_bitmap) {
      ASSERT_EQ(4, builder->null_count());
    }
    ASSERT_OK(builder->AppendArraySlice(span, 1, 0));
    ASSERT_EQ(12, builder->length());
    if (has_validity_bitmap) {
      ASSERT_EQ(4, builder->null_count());
    }
    ASSERT_OK(builder->AppendArraySlice(span, 1, 4));
    ASSERT_EQ(16, builder->length());
    if (has_validity_bitmap) {
      ASSERT_EQ(8, builder->null_count());
    }

    std::shared_ptr<Array> result;
    ASSERT_OK(builder->Finish(&result));
    ASSERT_OK(result->ValidateFull());
    ASSERT_EQ(16, result->length());
    if (has_validity_bitmap) {
      ASSERT_EQ(8, result->null_count());
    }
  }

  {
    ASSERT_OK_AND_ASSIGN(auto array, MakeArrayOfNull(null(), 16));
    NullBuilder builder(pool_);

    span.SetMembers(*array->data());
    ASSERT_OK(builder.AppendArraySlice(span, 0, 4));
    ASSERT_EQ(4, builder.length());
    ASSERT_OK(builder.AppendArraySlice(span, 0, 0));
    ASSERT_EQ(4, builder.length());
    ASSERT_OK(builder.AppendArraySlice(span, 1, 0));
    ASSERT_EQ(4, builder.length());
    ASSERT_OK(builder.AppendArraySlice(span, 1, 4));
    ASSERT_EQ(8, builder.length());
    std::shared_ptr<Array> result;
    ASSERT_OK(builder.Finish(&result));
    ASSERT_OK(result->ValidateFull());
    ASSERT_EQ(8, result->length());
    ASSERT_EQ(8, result->null_count());
  }
}

class TestBuilderAppendArraySlice : public TestArray {
 public:
  virtual void AssertResult(const Array& expected, const Array& actual) {
    AssertArraysEqual(expected, actual, true);
  }

  void CheckAppendArraySlice(const std::shared_ptr<DataType>& type) {
    auto rag = random::RandomArrayGenerator(0xdeadbeef);
    const int64_t total_length = 100;

    for (auto null_probability : {0.0, 0.1, 0.5, 1.0}) {
      auto array = rag.ArrayOf(type, total_length, null_probability);

      std::unique_ptr<ArrayBuilder> builder;
      ASSERT_OK(MakeBuilder(pool_, type, &builder));

      // Slice the array into multiple pieces
      ArrayVector slices;
      std::vector<int64_t> offsets = {0, 10, 10, 25, 60, 100};
      for (size_t i = 0; i < offsets.size() - 1; ++i) {
        int64_t start = offsets[i];
        int64_t length = offsets[i + 1] - offsets[i];
        auto slice = array->Slice(start, length);
        slices.push_back(slice);

        ArraySpan span(*slice->data());
        ASSERT_OK(builder->AppendArraySlice(span, 0, slice->length()));
      }

      std::shared_ptr<Array> actual;
      ASSERT_OK(builder->Finish(&actual));
      ASSERT_OK(actual->ValidateFull());

      ASSERT_OK_AND_ASSIGN(auto expected, Concatenate(slices, pool_));
      AssertResult(*expected, *actual);
    }
  }

  void CheckAppendArraySlice(const std::vector<std::shared_ptr<DataType>>& types) {
    for (const auto& type : types) {
      ARROW_SCOPED_TRACE("type = ", type->ToString());
      CheckAppendArraySlice(type);
    }
  }
};

TEST_F(TestBuilderAppendArraySlice, Primitives) {
  CheckAppendArraySlice(PrimitiveTypes());
}

TEST_F(TestBuilderAppendArraySlice, Temporals) { CheckAppendArraySlice(TemporalTypes()); }

TEST_F(TestBuilderAppendArraySlice, Intervals) { CheckAppendArraySlice(IntervalTypes()); }

TEST_F(TestBuilderAppendArraySlice, Durations) { CheckAppendArraySlice(DurationTypes()); }

TEST_F(TestBuilderAppendArraySlice, Decimals) {
  CheckAppendArraySlice(
      {decimal32(7, 2), decimal64(12, 2), decimal128(10, 2), decimal256(10, 2)});
}

TEST_F(TestBuilderAppendArraySlice, Nested) {
  CheckAppendArraySlice({list(int32()), large_list(int32()), list_view(int32()),
                         large_list_view(int32()), fixed_size_list(int32(), 3),
                         struct_({field("a", int32()), field("b", utf8())}),
                         sparse_union({field("a", int32()), field("b", utf8())}),
                         dense_union({field("a", int32()), field("b", utf8())})});
}

TEST_F(TestBuilderAppendArraySlice, FixedSizeBinary) {
  CheckAppendArraySlice(fixed_size_binary(10));
}

TEST_F(TestBuilderAppendArraySlice, Float16) { CheckAppendArraySlice(float16()); }

TEST_F(TestBuilderAppendArraySlice, RunEndEncoded) {
  CheckAppendArraySlice(run_end_encoded(int32(), utf8()));
  CheckAppendArraySlice(run_end_encoded(int32(), int64()));
}

// Dictionary types require a custom AssertResult because DictionaryBuilder
// re-encodes values based on discovery order. This can change both the
// dictionary and the indices, causing standard physical equality checks to fail.
//
// Example: Slicing values ["b", "a"] from an array with dictionary ["a", "b"]
// (indices [1, 0]) and appending them to a fresh builder results in a new
// dictionary ["b", "a"] (indices [0, 1]). Both represent the same logical
// data but differ physically.
class TestBuilderAppendArraySliceDictionary : public TestBuilderAppendArraySlice {
 public:
  void AssertResult(const Array& expected, const Array& actual) override {
    const auto& expected_dict = internal::checked_cast<const DictionaryArray&>(expected);
    const auto& actual_dict = internal::checked_cast<const DictionaryArray&>(actual);
    const auto& expected_values = *expected_dict.dictionary();
    const auto& actual_values = *actual_dict.dictionary();

    ASSERT_EQ(expected.length(), actual.length());
    for (int64_t i = 0; i < expected.length(); ++i) {
      if (expected.IsNull(i)) {
        ASSERT_TRUE(actual.IsNull(i));
      } else {
        ASSERT_FALSE(actual.IsNull(i));
        ASSERT_OK_AND_ASSIGN(auto expected_val,
                             expected_values.GetScalar(expected_dict.GetValueIndex(i)));
        ASSERT_OK_AND_ASSIGN(auto actual_val,
                             actual_values.GetScalar(actual_dict.GetValueIndex(i)));
        AssertScalarsEqual(*expected_val, *actual_val);
      }
    }
  }
};

TEST_F(TestBuilderAppendArraySliceDictionary, Dictionary) {
  CheckAppendArraySlice(dictionary(int8(), utf8()));
  CheckAppendArraySlice(dictionary(int32(), utf8()));
}

// GH-39976: Test out-of-line data size calculation in
// BinaryViewBuilder::AppendArraySlice.
TEST_F(TestArray, TestBinaryViewAppendArraySlice) {
  BinaryViewBuilder src_builder(pool_);
  ASSERT_OK(src_builder.AppendNull());
  ASSERT_OK(src_builder.Append("long string; not inlined"));
  ASSERT_EQ(2, src_builder.length());
  ASSERT_OK_AND_ASSIGN(auto src, src_builder.Finish());
  ASSERT_OK(src->ValidateFull());

  ArraySpan span;
  span.SetMembers(*src->data());
  BinaryViewBuilder dst_builder(pool_);
  ASSERT_OK(dst_builder.AppendArraySlice(span, 0, 1));
  ASSERT_EQ(1, dst_builder.length());
  ASSERT_OK(dst_builder.AppendArraySlice(span, 1, 1));
  ASSERT_EQ(2, dst_builder.length());
  ASSERT_OK_AND_ASSIGN(auto dst, dst_builder.Finish());
  ASSERT_OK(dst->ValidateFull());

  AssertArraysEqual(*src, *dst);
}

// GH-54924: ArraySpan::HasVariadicBuffers must look through extension types.
TEST_F(TestArray, TestBinaryViewExtensionArraySpanRoundtrip) {
  auto storage = ArrayFromJSON(
      binary_view(),
      R"([null, "short", "long string that is not inlined", "another somewhat long string"])");
  auto extension_type = binary_view_extension_type();
  auto extension_array = ExtensionType::WrapArray(extension_type, storage);
  ASSERT_OK(extension_array->ValidateFull());

  ArraySpan span(*extension_array->data());
  ASSERT_TRUE(span.HasVariadicBuffers());
  ASSERT_EQ(span.GetVariadicBuffers().size(), storage->data()->buffers.size() - 2);

  auto roundtripped = span.ToArray();
  ASSERT_OK(roundtripped->ValidateFull());
  AssertArraysEqual(*extension_array, *roundtripped);
  ASSERT_EQ(roundtripped->data()->buffers.size(),
            extension_array->data()->buffers.size());
}

TEST_F(TestArray, ValidateBuffersPrimitive) {
  auto empty_buffer = std::make_shared<Buffer>("");
  auto null_buffer = Buffer::FromString("\xff");
  auto data_buffer = Buffer::FromString("123456789abcdef0");

  auto data = ArrayData::Make(int64(), 2, {null_buffer, data_buffer});
  auto array = MakeArray(data);
  ASSERT_OK(array->ValidateFull());
  data = ArrayData::Make(boolean(), 8, {null_buffer, data_buffer});
  array = MakeArray(data);
  ASSERT_OK(array->ValidateFull());

  // Null buffer too small
  data = ArrayData::Make(int64(), 2, {empty_buffer, data_buffer});
  array = MakeArray(data);
  ASSERT_RAISES(Invalid, array->Validate());
  data = ArrayData::Make(boolean(), 9, {null_buffer, data_buffer});
  array = MakeArray(data);
  ASSERT_RAISES(Invalid, array->Validate());

  // Data buffer too small
  data = ArrayData::Make(int64(), 3, {null_buffer, data_buffer});
  array = MakeArray(data);
  ASSERT_RAISES(Invalid, array->Validate());

  // Null buffer absent but null_count > 0.
  data = ArrayData::Make(int64(), 2, {nullptr, data_buffer}, 1);
  array = MakeArray(data);
  ASSERT_RAISES(Invalid, array->Validate());

  //
  // With offset > 0
  //
  data = ArrayData::Make(int64(), 1, {null_buffer, data_buffer}, kUnknownNullCount, 1);
  array = MakeArray(data);
  ASSERT_OK(array->ValidateFull());
  data = ArrayData::Make(boolean(), 6, {null_buffer, data_buffer}, kUnknownNullCount, 2);
  array = MakeArray(data);
  ASSERT_OK(array->ValidateFull());

  // Null buffer too small
  data = ArrayData::Make(boolean(), 7, {null_buffer, data_buffer}, kUnknownNullCount, 2);
  array = MakeArray(data);
  ASSERT_RAISES(Invalid, array->Validate());

  // Data buffer too small
  data = ArrayData::Make(int64(), 2, {null_buffer, data_buffer}, kUnknownNullCount, 1);
  array = MakeArray(data);
  ASSERT_RAISES(Invalid, array->Validate());

  // Offset < 0
  data = ArrayData::Make(int64(), 2, {null_buffer, data_buffer}, kUnknownNullCount, -1);
  array = MakeArray(data);
  ASSERT_RAISES(Invalid, array->Validate());
}

// ----------------------------------------------------------------------
// Null type tests

TEST(TestNullBuilder, Basics) {
  NullBuilder builder;
  std::shared_ptr<Array> array;

  ASSERT_OK(builder.AppendNull());
  ASSERT_OK(builder.Append(nullptr));
  ASSERT_OK(builder.AppendNull());
  ASSERT_OK(builder.AppendNulls(2));
  ASSERT_EQ(5, builder.null_count());
  ASSERT_OK(builder.Finish(&array));

  const auto& null_array = checked_cast<NullArray&>(*array);
  ASSERT_EQ(null_array.length(), 5);
  ASSERT_EQ(null_array.null_count(), 5);
}

// ----------------------------------------------------------------------
// Test rechunking

TEST(TestRechunkArraysConsistently, Trivial) {
  std::vector<ArrayVector> groups, rechunked;
  rechunked = internal::RechunkArraysConsistently(groups);
  ASSERT_EQ(rechunked.size(), 0);

  std::shared_ptr<Array> a1, a2, b1;
  ArrayFromVector<Int16Type, int16_t>({}, &a1);
  ArrayFromVector<Int16Type, int16_t>({}, &a2);
  ArrayFromVector<Int32Type, int32_t>({}, &b1);

  groups = {{a1, a2}, {}, {b1}};
  rechunked = internal::RechunkArraysConsistently(groups);
  ASSERT_EQ(rechunked.size(), 3);

  for (auto& arrvec : rechunked) {
    for (auto& arr : arrvec) {
      AssertZeroPadded(*arr);
      TestInitialized(*arr);
    }
  }
}

TEST(TestRechunkArraysConsistently, Plain) {
  std::shared_ptr<Array> expected;
  std::shared_ptr<Array> a1, a2, a3, b1, b2, b3, b4;
  ArrayFromVector<Int16Type, int16_t>({1, 2, 3}, &a1);
  ArrayFromVector<Int16Type, int16_t>({4, 5}, &a2);
  ArrayFromVector<Int16Type, int16_t>({6, 7, 8, 9}, &a3);

  ArrayFromVector<Int32Type, int32_t>({41, 42}, &b1);
  ArrayFromVector<Int32Type, int32_t>({43, 44, 45}, &b2);
  ArrayFromVector<Int32Type, int32_t>({46, 47}, &b3);
  ArrayFromVector<Int32Type, int32_t>({48, 49}, &b4);

  ArrayVector a{a1, a2, a3};
  ArrayVector b{b1, b2, b3, b4};

  std::vector<ArrayVector> groups{a, b}, rechunked;
  rechunked = internal::RechunkArraysConsistently(groups);
  ASSERT_EQ(rechunked.size(), 2);
  auto ra = rechunked[0];
  auto rb = rechunked[1];

  ASSERT_EQ(ra.size(), 5);
  ArrayFromVector<Int16Type, int16_t>({1, 2}, &expected);
  ASSERT_ARRAYS_EQUAL(*ra[0], *expected);
  ArrayFromVector<Int16Type, int16_t>({3}, &expected);
  ASSERT_ARRAYS_EQUAL(*ra[1], *expected);
  ArrayFromVector<Int16Type, int16_t>({4, 5}, &expected);
  ASSERT_ARRAYS_EQUAL(*ra[2], *expected);
  ArrayFromVector<Int16Type, int16_t>({6, 7}, &expected);
  ASSERT_ARRAYS_EQUAL(*ra[3], *expected);
  ArrayFromVector<Int16Type, int16_t>({8, 9}, &expected);
  ASSERT_ARRAYS_EQUAL(*ra[4], *expected);

  ASSERT_EQ(rb.size(), 5);
  ArrayFromVector<Int32Type, int32_t>({41, 42}, &expected);
  ASSERT_ARRAYS_EQUAL(*rb[0], *expected);
  ArrayFromVector<Int32Type, int32_t>({43}, &expected);
  ASSERT_ARRAYS_EQUAL(*rb[1], *expected);
  ArrayFromVector<Int32Type, int32_t>({44, 45}, &expected);
  ASSERT_ARRAYS_EQUAL(*rb[2], *expected);
  ArrayFromVector<Int32Type, int32_t>({46, 47}, &expected);
  ASSERT_ARRAYS_EQUAL(*rb[3], *expected);
  ArrayFromVector<Int32Type, int32_t>({48, 49}, &expected);
  ASSERT_ARRAYS_EQUAL(*rb[4], *expected);

  for (auto& arrvec : rechunked) {
    for (auto& arr : arrvec) {
      AssertZeroPadded(*arr);
      TestInitialized(*arr);
    }
  }
}

// ----------------------------------------------------------------------
// Test SwapEndianArrayData

/// \brief Indicate if fields are equals.
///
/// \param[in] target ArrayData to be converted and tested
/// \param[in] expected result ArrayData
void AssertArrayDataEqualsWithSwapEndian(const std::shared_ptr<ArrayData>& target,
                                         const std::shared_ptr<ArrayData>& expected) {
  auto swap_array = MakeArray(*::arrow::internal::SwapEndianArrayData(target));
  auto expected_array = MakeArray(expected);
  ASSERT_ARRAYS_EQUAL(*swap_array, *expected_array);
  ASSERT_OK(swap_array->ValidateFull());
}

TEST(TestSwapEndianArrayData, PrimitiveType) {
  auto null_buffer = Buffer::FromString("\xff");
  auto data_int_buffer = Buffer::FromString("01234567");

  auto data = ArrayData::Make(null(), 0, {nullptr}, 0);
  auto expected_data = data;
  AssertArrayDataEqualsWithSwapEndian(data, expected_data);

  data = ArrayData::Make(boolean(), 8, {null_buffer, data_int_buffer}, 0);
  expected_data = data;
  AssertArrayDataEqualsWithSwapEndian(data, expected_data);

  data = ArrayData::Make(int8(), 8, {null_buffer, data_int_buffer}, 0);
  expected_data = data;
  AssertArrayDataEqualsWithSwapEndian(data, expected_data);

  data = ArrayData::Make(uint16(), 4, {null_buffer, data_int_buffer}, 0);
  auto data_int16_buffer = Buffer::FromString("10325476");
  expected_data = ArrayData::Make(uint16(), 4, {null_buffer, data_int16_buffer}, 0);
  AssertArrayDataEqualsWithSwapEndian(data, expected_data);

  data = ArrayData::Make(int32(), 2, {null_buffer, data_int_buffer}, 0);
  auto data_int32_buffer = Buffer::FromString("32107654");
  expected_data = ArrayData::Make(int32(), 2, {null_buffer, data_int32_buffer}, 0);
  AssertArrayDataEqualsWithSwapEndian(data, expected_data);

  data = ArrayData::Make(uint64(), 1, {null_buffer, data_int_buffer}, 0);
  auto data_int64_buffer = Buffer::FromString("76543210");
  expected_data = ArrayData::Make(uint64(), 1, {null_buffer, data_int64_buffer}, 0);
  AssertArrayDataEqualsWithSwapEndian(data, expected_data);

  auto data_4byte_buffer = Buffer::FromString(
      "\x01"
      "12\x01");
  data = ArrayData::Make(decimal32(9, 8), 1, {null_buffer, data_4byte_buffer});
  auto data_decimal32_buffer = Buffer::FromString(
      "\x01"
      "21\x01");
  expected_data =
      ArrayData::Make(decimal32(9, 8), 1, {null_buffer, data_decimal32_buffer}, 0);
  AssertArrayDataEqualsWithSwapEndian(data, expected_data);

  auto data_8byte_buffer = Buffer::FromString(
      "\x01"
      "123456\x01");
  data = ArrayData::Make(decimal64(18, 8), 1, {null_buffer, data_8byte_buffer});
  auto data_decimal64_buffer = Buffer::FromString(
      "\x01"
      "654321\x01");
  expected_data =
      ArrayData::Make(decimal64(18, 8), 1, {null_buffer, data_decimal64_buffer}, 0);
  AssertArrayDataEqualsWithSwapEndian(data, expected_data);

  auto data_16byte_buffer = Buffer::FromString(
      "\x01"
      "123456789abcde\x01");
  data = ArrayData::Make(decimal128(38, 10), 1, {null_buffer, data_16byte_buffer});
  auto data_decimal128_buffer = Buffer::FromString(
      "\x01"
      "edcba987654321\x01");
  expected_data =
      ArrayData::Make(decimal128(38, 10), 1, {null_buffer, data_decimal128_buffer}, 0);
  AssertArrayDataEqualsWithSwapEndian(data, expected_data);

  auto data_32byte_buffer = Buffer::FromString(
      "\x01"
      "123456789abcdef123456789ABCDEF\x01");
  data = ArrayData::Make(decimal256(76, 20), 1, {null_buffer, data_32byte_buffer});
  auto data_decimal256_buffer = Buffer::FromString(
      "\x01"
      "FEDCBA987654321fedcba987654321\x01");
  expected_data =
      ArrayData::Make(decimal256(76, 20), 1, {null_buffer, data_decimal256_buffer}, 0);
  AssertArrayDataEqualsWithSwapEndian(data, expected_data);

  auto data_float_buffer = Buffer::FromString("01200560");
  data = ArrayData::Make(float32(), 2, {null_buffer, data_float_buffer}, 0);
  auto data_float32_buffer = Buffer::FromString("02100650");
  expected_data = ArrayData::Make(float32(), 2, {null_buffer, data_float32_buffer}, 0);
  AssertArrayDataEqualsWithSwapEndian(data, expected_data);

  data = ArrayData::Make(float64(), 1, {null_buffer, data_float_buffer});
  auto data_float64_buffer = Buffer::FromString("06500210");
  expected_data = ArrayData::Make(float64(), 1, {null_buffer, data_float64_buffer}, 0);
  AssertArrayDataEqualsWithSwapEndian(data, expected_data);

  // With offset > 0
  data =
      ArrayData::Make(int64(), 1, {null_buffer, data_int_buffer}, kUnknownNullCount, 1);
  ASSERT_RAISES(Invalid, ::arrow::internal::SwapEndianArrayData(data));
}

std::shared_ptr<ArrayData> ReplaceBuffers(const std::shared_ptr<ArrayData>& data,
                                          const int32_t buffer_index,
                                          const std::vector<uint8_t>& buffer_data) {
  const auto test_data = data->Copy();
  test_data->buffers[buffer_index] =
      std::make_shared<Buffer>(buffer_data.data(), buffer_data.size());
  return test_data;
}

std::shared_ptr<ArrayData> ReplaceBuffersInChild(const std::shared_ptr<ArrayData>& data,
                                                 const int32_t child_index,
                                                 const std::vector<uint8_t>& child_data) {
  const auto test_data = data->Copy();
  // assume updating only buffer[1] in child_data
  auto child_array_data = test_data->child_data[child_index]->Copy();
  child_array_data->buffers[1] =
      std::make_shared<Buffer>(child_data.data(), child_data.size());
  test_data->child_data[child_index] = child_array_data;
  return test_data;
}

std::shared_ptr<ArrayData> ReplaceBuffersInDictionary(
    const std::shared_ptr<ArrayData>& data, const int32_t buffer_index,
    const std::vector<uint8_t>& buffer_data) {
  const auto test_data = data->Copy();
  auto dict_array_data = test_data->dictionary->Copy();
  dict_array_data->buffers[buffer_index] =
      std::make_shared<Buffer>(buffer_data.data(), buffer_data.size());
  test_data->dictionary = dict_array_data;
  return test_data;
}

TEST(TestSwapEndianArrayData, BinaryType) {
  auto array = ArrayFromJSON(binary(), R"(["0123", null, "45"])");
  const std::vector<uint8_t> offset1 =
#if ARROW_LITTLE_ENDIAN
      {0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 4, 0, 0, 0, 6};
#else
      {0, 0, 0, 0, 4, 0, 0, 0, 4, 0, 0, 0, 6, 0, 0, 0};
#endif
  auto expected_data = array->data();
  auto test_data = ReplaceBuffers(expected_data, 1, offset1);
  AssertArrayDataEqualsWithSwapEndian(test_data, expected_data);

  array = ArrayFromJSON(large_binary(), R"(["01234", null, "567"])");
  const std::vector<uint8_t> offset2 =
#if ARROW_LITTLE_ENDIAN
      {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 5,
       0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0, 8};
#else
      {0, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0,
       5, 0, 0, 0, 0, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0};
#endif
  expected_data = array->data();
  test_data = ReplaceBuffers(expected_data, 1, offset2);
  AssertArrayDataEqualsWithSwapEndian(test_data, expected_data);

  array = ArrayFromJSON(fixed_size_binary(3), R"(["012", null, "345"])");
  expected_data = array->data();
  AssertArrayDataEqualsWithSwapEndian(expected_data, expected_data);
}

TEST(TestSwapEndianArrayData, StringType) {
  auto array = ArrayFromJSON(utf8(), R"(["ABCD", null, "EF"])");
  const std::vector<uint8_t> offset1 =
#if ARROW_LITTLE_ENDIAN
      {0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 4, 0, 0, 0, 6};
#else
      {0, 0, 0, 0, 4, 0, 0, 0, 4, 0, 0, 0, 6, 0, 0, 0};
#endif
  auto expected_data = array->data();
  auto test_data = ReplaceBuffers(expected_data, 1, offset1);
  AssertArrayDataEqualsWithSwapEndian(test_data, expected_data);

  array = ArrayFromJSON(large_utf8(), R"(["ABCDE", null, "FGH"])");
  const std::vector<uint8_t> offset2 =
#if ARROW_LITTLE_ENDIAN
      {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 5,
       0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0, 8};
#else
      {0, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0,
       5, 0, 0, 0, 0, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0};
#endif
  expected_data = array->data();
  test_data = ReplaceBuffers(expected_data, 1, offset2);
  AssertArrayDataEqualsWithSwapEndian(test_data, expected_data);
}

TEST(TestSwapEndianArrayData, ListType) {
  auto type1 = std::make_shared<ListType>(int32());
  auto array = ArrayFromJSON(type1, "[[0, 1, 2, 3], null, [4, 5]]");
  const std::vector<uint8_t> offset1 =
#if ARROW_LITTLE_ENDIAN
      {0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 4, 0, 0, 0, 6};
#else
      {0, 0, 0, 0, 4, 0, 0, 0, 4, 0, 0, 0, 6, 0, 0, 0};
#endif
  const std::vector<uint8_t> data1 =
#if ARROW_LITTLE_ENDIAN
      {0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 4, 0, 0, 0, 5};
#else
      {0, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 4, 0, 0, 0, 5, 0, 0, 0};
#endif
  auto expected_data = array->data();
  auto test_data = ReplaceBuffers(expected_data, 1, offset1);
  test_data = ReplaceBuffersInChild(test_data, 0, data1);
  AssertArrayDataEqualsWithSwapEndian(test_data, expected_data);

  auto type2 = std::make_shared<LargeListType>(int64());
  array = ArrayFromJSON(type2, "[[0, 1, 2], null, [3]]");
  const std::vector<uint8_t> offset2 =
#if ARROW_LITTLE_ENDIAN
      {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3,
       0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 4};
#else
      {0, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0,
       3, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0};
#endif
  const std::vector<uint8_t> data2 =
#if ARROW_LITTLE_ENDIAN
      {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1,
       0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 3};
#else
      {0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0,
       2, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0};
#endif
  expected_data = array->data();
  test_data = ReplaceBuffers(expected_data, 1, offset2);
  test_data = ReplaceBuffersInChild(test_data, 0, data2);
  AssertArrayDataEqualsWithSwapEndian(test_data, expected_data);

  auto type3 = std::make_shared<FixedSizeListType>(int32(), 2);
  array = ArrayFromJSON(type3, "[[0, 1], null, [2, 3]]");
  expected_data = array->data();
  const std::vector<uint8_t> data3 =
#if ARROW_LITTLE_ENDIAN
      {0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 3};
#else
      {0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0};
#endif
  test_data = ReplaceBuffersInChild(expected_data, 0, data3);
  AssertArrayDataEqualsWithSwapEndian(test_data, expected_data);
}

TEST(TestSwapEndianArrayData, DictionaryType) {
  auto type = dictionary(int32(), int16());
  auto dict = ArrayFromJSON(int16(), "[4, 5, 6, 7]");
  DictionaryArray array(type, ArrayFromJSON(int32(), "[0, 2, 3]"), dict);
  auto expected_data = array.data();
  const std::vector<uint8_t> data1 =
#if ARROW_LITTLE_ENDIAN
      {0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 3};
#else
      {0, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0};
#endif
  const std::vector<uint8_t> data2 =
#if ARROW_LITTLE_ENDIAN
      {0, 4, 0, 5, 0, 6, 0, 7};
#else
      {4, 0, 5, 0, 6, 0, 7, 0};
#endif
  auto test_data = ReplaceBuffers(expected_data, 1, data1);
  test_data = ReplaceBuffersInDictionary(test_data, 1, data2);
  // dictionary must be explicitly swapped
  test_data->dictionary = *::arrow::internal::SwapEndianArrayData(test_data->dictionary);
  AssertArrayDataEqualsWithSwapEndian(test_data, expected_data);
}

TEST(TestSwapEndianArrayData, StructType) {
  auto array = ArrayFromJSON(struct_({field("a", int32()), field("b", utf8())}),
                             R"([{"a": 4, "b": null}, {"a": null, "b": "foo"}])");
  auto expected_data = array->data();
  const std::vector<uint8_t> data1 =
#if ARROW_LITTLE_ENDIAN
      {0, 0, 0, 4, 0, 0, 0, 0};
#else
      {4, 0, 0, 0, 0, 0, 0, 0};
#endif
  const std::vector<uint8_t> data2 =
#if ARROW_LITTLE_ENDIAN
      {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3};
#else
      {0, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0};
#endif
  auto test_data = ReplaceBuffersInChild(expected_data, 0, data1);
  test_data = ReplaceBuffersInChild(test_data, 1, data2);
  AssertArrayDataEqualsWithSwapEndian(test_data, expected_data);
}

TEST(TestSwapEndianArrayData, RunEndEncodedType) {
  auto run_ends = ArrayFromJSON(int32(), "[2, 5]");
  auto values = ArrayFromJSON(int16(), "[4, 5]");
  ASSERT_OK_AND_ASSIGN(auto array, RunEndEncodedArray::Make(5, run_ends, values));
  auto expected_data = array->data();
  const std::vector<uint8_t> run_ends_data =
#if ARROW_LITTLE_ENDIAN
      {0, 0, 0, 2, 0, 0, 0, 5};
#else
      {2, 0, 0, 0, 5, 0, 0, 0};
#endif
  const std::vector<uint8_t> values_data =
#if ARROW_LITTLE_ENDIAN
      {0, 4, 0, 5};
#else
      {4, 0, 5, 0};
#endif
  auto test_data = ReplaceBuffersInChild(expected_data, 0, run_ends_data);
  test_data = ReplaceBuffersInChild(test_data, 1, values_data);
  AssertArrayDataEqualsWithSwapEndian(test_data, expected_data);
}

TEST(TestSwapEndianArrayData, UnionType) {
  auto expected_i8 = ArrayFromJSON(int8(), "[127, null, null, null, null]");
  auto expected_str = ArrayFromJSON(utf8(), R"([null, "abcd", null, null, ""])");
  auto expected_i32 = ArrayFromJSON(int32(), "[null, null, 1, 2, null]");
  std::vector<uint8_t> expected_types_vector;
  expected_types_vector.push_back(Type::INT8);
  expected_types_vector.insert(expected_types_vector.end(), 2, Type::STRING);
  expected_types_vector.insert(expected_types_vector.end(), 2, Type::INT32);
  std::shared_ptr<Array> expected_types;
  ArrayFromVector<Int8Type, uint8_t>(expected_types_vector, &expected_types);
  auto arr1 = SparseUnionArray::Make(
      *expected_types, {expected_i8, expected_str, expected_i32}, {"i8", "str", "i32"},
      {Type::INT8, Type::STRING, Type::INT32});
  auto expected_data = (*arr1)->data();
  const std::vector<uint8_t> data1a =
#if ARROW_LITTLE_ENDIAN
      {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 4, 0, 0, 0, 4, 0, 0, 0, 4};
#else
      {0, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 4, 0, 0, 0, 4, 0, 0, 0, 4, 0, 0, 0};
#endif
  const std::vector<uint8_t> data1b =
#if ARROW_LITTLE_ENDIAN
      {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 0};
#else
      {0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0};
#endif
  auto test_data = ReplaceBuffersInChild(expected_data, 1, data1a);
  test_data = ReplaceBuffersInChild(test_data, 2, data1b);
  AssertArrayDataEqualsWithSwapEndian(test_data, expected_data);

  expected_i8 = ArrayFromJSON(int8(), "[33, 10, -10]");
  expected_str = ArrayFromJSON(utf8(), R"(["abc", "", "def"])");
  expected_i32 = ArrayFromJSON(int32(), "[1, -259, 2]");
  auto expected_offsets = ArrayFromJSON(int32(), "[0, 0, 0, 1, 1, 1, 2, 2, 2]");
  auto arr2 = DenseUnionArray::Make(
      *expected_types, *expected_offsets, {expected_i8, expected_str, expected_i32},
      {"i8", "str", "i32"}, {Type::INT8, Type::STRING, Type::INT32});
  expected_data = (*arr2)->data();
  const std::vector<uint8_t> data2a =
#if ARROW_LITTLE_ENDIAN
      {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0,
       0, 1, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 2, 0, 0, 0, 2};
#else
      {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 1, 0,
       0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 2, 0, 0, 0, 2, 0, 0, 0};
#endif
  const std::vector<uint8_t> data2b =
#if ARROW_LITTLE_ENDIAN
      {0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 3, 0, 0, 0, 6};
#else
      {0, 0, 0, 0, 3, 0, 0, 0, 3, 0, 0, 0, 6, 0, 0, 0};
#endif
  const std::vector<uint8_t> data2c =
#if ARROW_LITTLE_ENDIAN
      {0, 0, 0, 1, 255, 255, 254, 253, 0, 0, 0, 2};
#else
      {1, 0, 0, 0, 253, 254, 255, 255, 2, 0, 0, 0};
#endif
  test_data = ReplaceBuffers(expected_data, 2, data2a);
  test_data = ReplaceBuffersInChild(test_data, 1, data2b);
  test_data = ReplaceBuffersInChild(test_data, 2, data2c);
  AssertArrayDataEqualsWithSwapEndian(test_data, expected_data);
}

TEST(TestSwapEndianArrayData, ExtensionType) {
  auto array_int16 = ArrayFromJSON(int16(), "[0, 1, 2, 3]");
  auto ext_data = array_int16->data()->Copy();
  ext_data->type = std::make_shared<SmallintType>();
  auto array = MakeArray(ext_data);
  auto expected_data = array->data();
  const std::vector<uint8_t> data =
#if ARROW_LITTLE_ENDIAN
      {0, 0, 0, 1, 0, 2, 0, 3};
#else
      {0, 0, 1, 0, 2, 0, 3, 0};
#endif
  auto test_data = ReplaceBuffers(expected_data, 1, data);
  AssertArrayDataEqualsWithSwapEndian(test_data, expected_data);
}

TEST(TestSwapEndianArrayData, MonthDayNanoInterval) {
  auto array = ArrayFromJSON(month_day_nano_interval(), R"([[0, 1, 2],
                                                          [5000, 200, 3000000000]])");
  auto expected_array =
      ArrayFromJSON(month_day_nano_interval(), R"([[0, 16777216, 144115188075855872],
                                                          [-2012020736, -939524096, 26688110733557760]])");

  auto swap_array = MakeArray(*::arrow::internal::SwapEndianArrayData(array->data()));
  EXPECT_TRUE(!swap_array->Equals(array));
  ASSERT_ARRAYS_EQUAL(*swap_array, *expected_array);
  ASSERT_ARRAYS_EQUAL(
      *MakeArray(*::arrow::internal::SwapEndianArrayData(swap_array->data())), *array);
  ASSERT_OK(swap_array->ValidateFull());
}

DataTypeVector SwappableTypes() {
  return DataTypeVector{int8(),
                        int16(),
                        int32(),
                        int64(),
                        uint8(),
                        uint16(),
                        uint32(),
                        uint64(),
                        decimal32(8, 1),
                        decimal64(16, 2),
                        decimal128(19, 4),
                        decimal256(37, 8),
                        timestamp(TimeUnit::MICRO, ""),
                        time32(TimeUnit::SECOND),
                        time64(TimeUnit::NANO),
                        date32(),
                        date64(),
                        day_time_interval(),
                        month_interval(),
                        month_day_nano_interval(),
                        binary(),
                        utf8(),
                        large_binary(),
                        large_utf8(),
                        list(int16()),
                        large_list(int16()),
                        list_view(int16()),
                        large_list_view(int16()),
                        dictionary(int16(), utf8())};
}

TEST(TestSwapEndianArrayData, RandomData) {
  random::RandomArrayGenerator rng(42);

  for (const auto& type : SwappableTypes()) {
    ARROW_SCOPED_TRACE("type = ", type->ToString());
    auto arr = rng.ArrayOf(*field("", type), /*size=*/31);
    ASSERT_OK_AND_ASSIGN(auto swapped_data,
                         ::arrow::internal::SwapEndianArrayData(arr->data()));
    auto swapped = MakeArray(swapped_data);
    ASSERT_OK_AND_ASSIGN(auto roundtripped_data,
                         ::arrow::internal::SwapEndianArrayData(swapped_data));
    auto roundtripped = MakeArray(roundtripped_data);
    ASSERT_OK(roundtripped->ValidateFull());

    AssertArraysEqual(*arr, *roundtripped, /*verbose=*/true);
    if (type->id() == Type::INT8 || type->id() == Type::UINT8) {
      AssertArraysEqual(*arr, *swapped, /*verbose=*/true);
    } else {
      // Random generated data is unlikely to be made of byte-palindromes
      ASSERT_FALSE(arr->Equals(*swapped));
    }
  }
}

TEST(TestSwapEndianArrayData, InvalidLength) {
  // IPC-incoming data may be invalid, SwapEndianArrayData shouldn't crash
  // by accessing memory out of bounds.
  random::RandomArrayGenerator rng(42);

  for (const auto& type : SwappableTypes()) {
    ARROW_SCOPED_TRACE("type = ", type->ToString());
    ASSERT_OK_AND_ASSIGN(auto arr, MakeArrayOfNull(type, 0));
    auto data = arr->data();
    // Fake length
    data->length = 123456789;
    ASSERT_OK_AND_ASSIGN(auto swapped_data, ::arrow::internal::SwapEndianArrayData(data));
    auto swapped = MakeArray(swapped_data);
    ASSERT_RAISES(Invalid, swapped->Validate());
  }
}

class TestArrayDataStatistics : public ::testing::Test {
 public:
  void SetUp() {
    valids_ = {1, 0, 1, 1};
    row_count_ = static_cast<int64_t>(valids_.size());
    null_count_ = std::count(valids_.begin(), valids_.end(), 0);
    distinct_count_ = 3.0;
    max_byte_width_ = 4.0;
    average_byte_width_ = 4.0;
    null_buffer_ = *internal::BytesToBits(valids_);
    values_ = {1, 0, 3, -4};
    min_ = *std::min_element(values_.begin(), values_.end());
    max_ = *std::max_element(values_.begin(), values_.end());
    values_buffer_ = Buffer::FromVector(values_);
    data_ = ArrayData::Make(int32(), values_.size(), {null_buffer_, values_buffer_},
                            null_count_);
    data_->statistics = std::make_shared<ArrayStatistics>();
    data_->statistics->row_count = row_count_;
    data_->statistics->null_count = null_count_;
    data_->statistics->distinct_count = distinct_count_;
    data_->statistics->max_byte_width = max_byte_width_;
    data_->statistics->average_byte_width = average_byte_width_;
    data_->statistics->is_average_byte_width_exact = true;
    data_->statistics->min = min_;
    data_->statistics->is_min_exact = true;
    data_->statistics->max = max_;
    data_->statistics->is_max_exact = true;
  }

 protected:
  std::vector<uint8_t> valids_;
  int64_t row_count_;
  int64_t null_count_;
  double distinct_count_;
  double max_byte_width_;
  double average_byte_width_;
  std::shared_ptr<Buffer> null_buffer_;
  std::vector<int32_t> values_;
  int64_t min_;
  int64_t max_;
  std::shared_ptr<Buffer> values_buffer_;
  std::shared_ptr<ArrayData> data_;
};

TEST_F(TestArrayDataStatistics, MoveConstructor) {
  ArrayData copied_data(*data_);
  ArrayData moved_data(std::move(copied_data));

  ASSERT_TRUE(moved_data.statistics->row_count.has_value());
  ASSERT_EQ(row_count_, std::get<int64_t>(moved_data.statistics->row_count.value()));

  ASSERT_TRUE(moved_data.statistics->null_count.has_value());
  ASSERT_EQ(null_count_, std::get<int64_t>(moved_data.statistics->null_count.value()));

  ASSERT_TRUE(moved_data.statistics->distinct_count.has_value());
  ASSERT_DOUBLE_EQ(distinct_count_,
                   std::get<double>(moved_data.statistics->distinct_count.value()));

  ASSERT_TRUE(moved_data.statistics->max_byte_width.has_value());
  ASSERT_DOUBLE_EQ(max_byte_width_,
                   std::get<double>(moved_data.statistics->max_byte_width.value()));

  ASSERT_TRUE(moved_data.statistics->average_byte_width.has_value());
  ASSERT_DOUBLE_EQ(average_byte_width_,
                   moved_data.statistics->average_byte_width.value());
  ASSERT_TRUE(moved_data.statistics->is_average_byte_width_exact);

  ASSERT_TRUE(moved_data.statistics->min.has_value());
  ASSERT_TRUE(std::holds_alternative<int64_t>(moved_data.statistics->min.value()));
  ASSERT_EQ(min_, std::get<int64_t>(moved_data.statistics->min.value()));
  ASSERT_TRUE(moved_data.statistics->is_min_exact);

  ASSERT_TRUE(moved_data.statistics->max.has_value());
  ASSERT_TRUE(std::holds_alternative<int64_t>(moved_data.statistics->max.value()));
  ASSERT_EQ(max_, std::get<int64_t>(moved_data.statistics->max.value()));
  ASSERT_TRUE(moved_data.statistics->is_max_exact);
}

TEST_F(TestArrayDataStatistics, CopyConstructor) {
  ArrayData copied_data(*data_);

  ASSERT_TRUE(copied_data.statistics->row_count.has_value());
  ASSERT_EQ(row_count_, std::get<int64_t>(copied_data.statistics->row_count.value()));

  ASSERT_TRUE(copied_data.statistics->null_count.has_value());
  ASSERT_EQ(null_count_, std::get<int64_t>(copied_data.statistics->null_count.value()));

  ASSERT_TRUE(copied_data.statistics->distinct_count.has_value());
  ASSERT_DOUBLE_EQ(distinct_count_,
                   std::get<double>(copied_data.statistics->distinct_count.value()));

  ASSERT_TRUE(copied_data.statistics->max_byte_width.has_value());
  ASSERT_DOUBLE_EQ(max_byte_width_,
                   std::get<double>(copied_data.statistics->max_byte_width.value()));

  ASSERT_TRUE(copied_data.statistics->average_byte_width.has_value());
  ASSERT_DOUBLE_EQ(average_byte_width_,
                   copied_data.statistics->average_byte_width.value());
  ASSERT_TRUE(copied_data.statistics->is_average_byte_width_exact);

  ASSERT_TRUE(copied_data.statistics->min.has_value());
  ASSERT_TRUE(std::holds_alternative<int64_t>(copied_data.statistics->min.value()));
  ASSERT_EQ(min_, std::get<int64_t>(copied_data.statistics->min.value()));
  ASSERT_TRUE(copied_data.statistics->is_min_exact);

  ASSERT_TRUE(copied_data.statistics->max.has_value());
  ASSERT_TRUE(std::holds_alternative<int64_t>(copied_data.statistics->max.value()));
  ASSERT_EQ(max_, std::get<int64_t>(copied_data.statistics->max.value()));
  ASSERT_TRUE(copied_data.statistics->is_max_exact);
}

TEST_F(TestArrayDataStatistics, MoveAssignment) {
  ArrayData copied_data(*data_);
  ArrayData moved_data;
  moved_data = std::move(copied_data);

  ASSERT_TRUE(moved_data.statistics->row_count.has_value());
  ASSERT_EQ(row_count_, std::get<int64_t>(moved_data.statistics->row_count.value()));

  ASSERT_TRUE(moved_data.statistics->null_count.has_value());
  ASSERT_EQ(null_count_, std::get<int64_t>(moved_data.statistics->null_count.value()));

  ASSERT_TRUE(moved_data.statistics->distinct_count.has_value());
  ASSERT_DOUBLE_EQ(distinct_count_,
                   std::get<double>(moved_data.statistics->distinct_count.value()));

  ASSERT_TRUE(moved_data.statistics->max_byte_width.has_value());
  ASSERT_DOUBLE_EQ(max_byte_width_,
                   std::get<double>(moved_data.statistics->max_byte_width.value()));

  ASSERT_TRUE(moved_data.statistics->average_byte_width.has_value());
  ASSERT_DOUBLE_EQ(average_byte_width_,
                   moved_data.statistics->average_byte_width.value());
  ASSERT_TRUE(moved_data.statistics->is_average_byte_width_exact);

  ASSERT_TRUE(moved_data.statistics->min.has_value());
  ASSERT_TRUE(std::holds_alternative<int64_t>(moved_data.statistics->min.value()));
  ASSERT_EQ(min_, std::get<int64_t>(moved_data.statistics->min.value()));
  ASSERT_TRUE(moved_data.statistics->is_min_exact);

  ASSERT_TRUE(moved_data.statistics->max.has_value());
  ASSERT_TRUE(std::holds_alternative<int64_t>(moved_data.statistics->max.value()));
  ASSERT_EQ(max_, std::get<int64_t>(moved_data.statistics->max.value()));
  ASSERT_TRUE(moved_data.statistics->is_max_exact);
}

TEST_F(TestArrayDataStatistics, CopyAssignment) {
  ArrayData copied_data;
  copied_data = *data_;

  ASSERT_TRUE(copied_data.statistics->row_count.has_value());
  ASSERT_EQ(row_count_, std::get<int64_t>(copied_data.statistics->row_count.value()));

  ASSERT_TRUE(copied_data.statistics->null_count.has_value());
  ASSERT_EQ(null_count_, std::get<int64_t>(copied_data.statistics->null_count.value()));

  ASSERT_TRUE(copied_data.statistics->distinct_count.has_value());
  ASSERT_DOUBLE_EQ(distinct_count_,
                   std::get<double>(copied_data.statistics->distinct_count.value()));

  ASSERT_TRUE(copied_data.statistics->max_byte_width.has_value());
  ASSERT_DOUBLE_EQ(max_byte_width_,
                   std::get<double>(copied_data.statistics->max_byte_width.value()));

  ASSERT_TRUE(copied_data.statistics->average_byte_width.has_value());
  ASSERT_DOUBLE_EQ(average_byte_width_,
                   copied_data.statistics->average_byte_width.value());
  ASSERT_TRUE(copied_data.statistics->is_average_byte_width_exact);

  ASSERT_TRUE(copied_data.statistics->min.has_value());
  ASSERT_TRUE(std::holds_alternative<int64_t>(copied_data.statistics->min.value()));
  ASSERT_EQ(min_, std::get<int64_t>(copied_data.statistics->min.value()));
  ASSERT_TRUE(copied_data.statistics->is_min_exact);

  ASSERT_TRUE(copied_data.statistics->max.has_value());
  ASSERT_TRUE(std::holds_alternative<int64_t>(copied_data.statistics->max.value()));
  ASSERT_EQ(max_, std::get<int64_t>(copied_data.statistics->max.value()));
  ASSERT_TRUE(copied_data.statistics->is_max_exact);
}

TEST_F(TestArrayDataStatistics, CopyTo) {
  ASSERT_OK_AND_ASSIGN(auto copied_data,
                       data_->CopyTo(arrow::default_cpu_memory_manager()));

  ASSERT_TRUE(copied_data->statistics->row_count.has_value());
  ASSERT_EQ(row_count_, std::get<int64_t>(copied_data->statistics->row_count.value()));

  ASSERT_TRUE(copied_data->statistics->null_count.has_value());
  ASSERT_EQ(null_count_, std::get<int64_t>(copied_data->statistics->null_count.value()));

  ASSERT_TRUE(copied_data->statistics->min.has_value());
  ASSERT_TRUE(std::holds_alternative<int64_t>(copied_data->statistics->min.value()));
  ASSERT_EQ(min_, std::get<int64_t>(copied_data->statistics->min.value()));
  ASSERT_TRUE(copied_data->statistics->is_min_exact);

  ASSERT_TRUE(copied_data->statistics->max.has_value());
  ASSERT_TRUE(std::holds_alternative<int64_t>(copied_data->statistics->max.value()));
  ASSERT_EQ(max_, std::get<int64_t>(copied_data->statistics->max.value()));
  ASSERT_TRUE(copied_data->statistics->is_max_exact);
}

TEST_F(TestArrayDataStatistics, Slice) {
  auto sliced_data = data_->Slice(0, 1);
  ASSERT_FALSE(sliced_data->statistics);
}

TEST_F(TestArray, ArangeInvalidInputs) {
  // step == 0 is always invalid
  ASSERT_RAISES(Invalid, Arange(0, 10, 0, pool_));

  // Byte count overflows uint64 (size = 2^63 - 1)
  ASSERT_RAISES(Invalid, Arange(0, INT64_MAX, 1, pool_));

  // Byte count fits uint64 but exceeds INT64_MAX (size = 2^60 + 8)
  ASSERT_RAISES(Invalid, Arange(0, (1LL << 60) + 8, 1, pool_));

  // Negative step over the full domain (range = 2^64 - 1)
  ASSERT_RAISES(Invalid, Arange(INT64_MAX, INT64_MIN, -1, pool_));
}

TEST_F(TestArray, ArangeBasicPositiveStep) {
  auto expected = ArrayFromJSON(int64(), "[0, 1, 2, 3, 4, 5, 6, 7, 8, 9]");
  ASSERT_OK_AND_ASSIGN(auto result, Arange(0, 10, 1, pool_));
  ASSERT_ARRAYS_EQUAL(*expected, *result);

  expected = ArrayFromJSON(int64(), "[0, 3, 6, 9]");
  ASSERT_OK_AND_ASSIGN(result, Arange(0, 10, 3, pool_));
  ASSERT_ARRAYS_EQUAL(*expected, *result);

  expected = ArrayFromJSON(int64(), "[-5, -3, -1, 1, 3]");
  ASSERT_OK_AND_ASSIGN(result, Arange(-5, 5, 2, pool_));
  ASSERT_ARRAYS_EQUAL(*expected, *result);
}

TEST_F(TestArray, ArangeBasicNegativeStep) {
  auto expected = ArrayFromJSON(int64(), "[10, 9, 8, 7, 6, 5, 4, 3, 2, 1]");
  ASSERT_OK_AND_ASSIGN(auto result, Arange(10, 0, -1, pool_));
  ASSERT_ARRAYS_EQUAL(*expected, *result);

  expected = ArrayFromJSON(int64(), "[10, 7, 4, 1]");
  ASSERT_OK_AND_ASSIGN(result, Arange(10, 0, -3, pool_));
  ASSERT_ARRAYS_EQUAL(*expected, *result);

  expected = ArrayFromJSON(int64(), "[5, 2, -1, -4]");
  ASSERT_OK_AND_ASSIGN(result, Arange(5, -7, -3, pool_));
  ASSERT_ARRAYS_EQUAL(*expected, *result);
}

TEST_F(TestArray, ArangeEmptyRanges) {
  ASSERT_OK_AND_ASSIGN(auto result, Arange(10, 5, 1, pool_));
  ASSERT_EQ(result->length(), 0);

  ASSERT_OK_AND_ASSIGN(result, Arange(5, 10, -1, pool_));
  ASSERT_EQ(result->length(), 0);

  ASSERT_OK_AND_ASSIGN(result, Arange(5, 5, 1, pool_));
  ASSERT_EQ(result->length(), 0);
}

TEST_F(TestArray, ArangeBoundaryValues) {
  // Positive-step, with range = 2^64 - 1
  auto expected = ArrayFromJSON(
      int64(), "[-9223372036854775808, -4611686018427387904, 0, 4611686018427387904]");
  ASSERT_OK_AND_ASSIGN(auto result, Arange(INT64_MIN, INT64_MAX, 1LL << 62, pool_));
  ASSERT_ARRAYS_EQUAL(*expected, *result);

  // Negative-step mirror, also with range = 2^64 - 1
  expected = ArrayFromJSON(
      int64(), "[9223372036854775807, 4611686018427387903, -1, -4611686018427387905]");
  ASSERT_OK_AND_ASSIGN(result, Arange(INT64_MAX, INT64_MIN, -(1LL << 62), pool_));
  ASSERT_ARRAYS_EQUAL(*expected, *result);

  // step == INT64_MIN is valid: |step| is computed in unsigned arithmetic
  expected = ArrayFromJSON(int64(), "[10]");
  ASSERT_OK_AND_ASSIGN(result, Arange(10, 0, INT64_MIN, pool_));
  ASSERT_ARRAYS_EQUAL(*expected, *result);

  expected = ArrayFromJSON(int64(), "[9223372036854775807, -1]");
  ASSERT_OK_AND_ASSIGN(result, Arange(INT64_MAX, INT64_MIN, INT64_MIN, pool_));
  ASSERT_ARRAYS_EQUAL(*expected, *result);

  // Endpoints on the int64 rails
  expected = ArrayFromJSON(int64(), "[-9223372036854775808, -9223372036854775807]");
  ASSERT_OK_AND_ASSIGN(result, Arange(INT64_MIN, INT64_MIN + 2, 1, pool_));
  ASSERT_ARRAYS_EQUAL(*expected, *result);

  expected = ArrayFromJSON(int64(), "[9223372036854775805, 9223372036854775806]");
  ASSERT_OK_AND_ASSIGN(result, Arange(INT64_MAX - 2, INT64_MAX, 1, pool_));
  ASSERT_ARRAYS_EQUAL(*expected, *result);
}

}  // namespace arrow
