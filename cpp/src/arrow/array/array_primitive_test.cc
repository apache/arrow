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

#include "arrow/array/array_primitive.h"
#include "arrow/array/builder_dict.h"
#include "arrow/array/builder_primitive.h"
#include "arrow/array/builder_time.h"
#include "arrow/compare.h"
#include "arrow/scalar.h"
#include "arrow/testing/builder.h"
#include "arrow/testing/gtest_compat.h"
#include "arrow/testing/gtest_util.h"
#include "arrow/testing/random.h"
#include "arrow/testing/util.h"
#include "arrow/util/bitmap_builders.h"
#include "arrow/util/checked_cast.h"
#include "arrow/util/float16.h"
#include "arrow/util/range.h"

namespace arrow {

using internal::checked_cast;
using internal::checked_pointer_cast;
using util::Float16;

// ----------------------------------------------------------------------
// Primitive type tests

TEST(TestPrimitiveArray, CtorNoValidityBitmap) {
  // ARROW-8863
  std::shared_ptr<Buffer> data = *AllocateBuffer(40);
  Int32Array arr(10, data);
  ASSERT_EQ(arr.data()->null_count, 0);
}

TEST(TestPrimitiveArray, ToTensor) {
  const std::vector<int64_t> shape = {5};
  const std::vector<int64_t> strides = {sizeof(int32_t)};

  auto array = ArrayFromJSON(int32(), "[1, 2, 3, 4, 5]");
  ASSERT_OK_AND_ASSIGN(auto tensor, array->ToTensor());
  ASSERT_OK(tensor->Validate());

  EXPECT_EQ(int32(), tensor->type());
  EXPECT_EQ(shape, tensor->shape());
  EXPECT_EQ(strides, tensor->strides());
  EXPECT_TRUE(tensor->is_contiguous());
  EXPECT_TRUE(
      TensorFromJSON(int32(), "[1, 2, 3, 4, 5]", shape, strides)->Equals(*tensor));
}

TEST(TestPrimitiveArray, ToTensorSliced) {
  const std::vector<int64_t> shape = {3};
  const std::vector<int64_t> strides = {sizeof(int64_t)};

  auto array = ArrayFromJSON(int64(), "[1, 2, 3, 4, 5]")->Slice(2);
  ASSERT_OK_AND_ASSIGN(auto tensor, array->ToTensor());
  ASSERT_OK(tensor->Validate());

  EXPECT_EQ(shape, tensor->shape());
  EXPECT_TRUE(TensorFromJSON(int64(), "[3, 4, 5]", shape, strides)->Equals(*tensor));
}

TEST(TestPrimitiveArray, ZeroLength) {
  Int64Builder builder;
  ASSERT_OK_AND_ASSIGN(auto array, builder.Finish());

  ASSERT_OK_AND_ASSIGN(auto tensor, array->ToTensor());
  ASSERT_OK(tensor->Validate());

  EXPECT_EQ(int64(), tensor->type());
  EXPECT_EQ(std::vector<int64_t>{0}, tensor->shape());
  EXPECT_EQ(std::vector<int64_t>{sizeof(int64_t)}, tensor->strides());
}

TEST(TestPrimitiveArray, ToTensorNulls) {
  // Nulls are ignored, leaving unspecified values in the output tensor.
  auto array = ArrayFromJSON(int32(), "[1, null, 3]");

  // Default behaviour is to not allow nulls
  ASSERT_RAISES(Invalid, array->ToTensor());

  // Nulls are ignored, leaving unspecified values in the output tensor.
  ASSERT_OK_AND_ASSIGN(auto tensor, array->ToTensor(/* allow_nulls= */ true));
  ASSERT_OK(tensor->Validate());
  ASSERT_EQ(tensor->Value<Int32Type>({0}), 1);
  ASSERT_EQ(tensor->Value<Int32Type>({2}), 3);
  EXPECT_EQ(std::vector<int64_t>{3}, tensor->shape());
}

TEST(TestPrimitiveArray, ToTensorUnsupportedType) {
  auto array = ArrayFromJSON(date32(), "[1, 2, 3]");
  ASSERT_RAISES(TypeError, array->ToTensor());
  ASSERT_RAISES(TypeError, ArrayFromJSON(utf8(), R"(["a"])")->ToTensor());
}

class TestBuilder : public ::testing::Test {
 protected:
  MemoryPool* pool_ = default_memory_pool();
  std::shared_ptr<DataType> type_;
};

TEST_F(TestBuilder, TestReserve) {
  UInt8Builder builder(pool_);

  ASSERT_OK(builder.Resize(1000));
  ASSERT_EQ(1000, builder.capacity());

  // Reserve overallocates for small upsizes.
  ASSERT_OK(builder.Reserve(1030));
  ASSERT_GE(builder.capacity(), 2000);
}

TEST_F(TestBuilder, TestResizeDownsize) {
  UInt8Builder builder(pool_);

  ASSERT_OK(builder.Resize(1000));
  ASSERT_EQ(1000, builder.capacity());
  ASSERT_EQ(0, builder.length());
  ASSERT_OK(builder.AppendNulls(500));
  ASSERT_EQ(1000, builder.capacity());
  ASSERT_EQ(500, builder.length());

  // Can downsize below current capacity
  ASSERT_OK(builder.Resize(500));
  // ... but not below current populated length
  ASSERT_RAISES(Invalid, builder.Resize(499));
  ASSERT_GE(500, builder.capacity());
  ASSERT_EQ(500, builder.length());
}

// Fails each allocation of a Resize() in turn. The capacity that the builder reports
// afterwards must be backed by every one of its buffers, and the builder must keep
// working once allocations succeed again.
TEST_F(TestBuilder, FailedResizeKeepsCapacityWithinBuffers) {
  constexpr int64_t kLength = 1024;
  struct ResizeCase {
    int64_t initial_length;
    int64_t initial_capacity;
    int64_t new_capacity;
  };
  // Grow an empty builder, a full one and a partly filled one, and shrink one
  const std::vector<ResizeCase> cases = {{0, 0, kLength},
                                         {kLength, kLength, 2 * kLength},
                                         {kLength, 2 * kLength, 4 * kLength},
                                         {kLength, 4 * kLength, 2 * kLength}};
  for (const auto& type : {boolean(), int32(), fixed_size_binary(4), binary(),
                           binary_view(), list_view(int32())}) {
    auto expected = random::RandomArrayGenerator(42).ArrayOf(type, 4 * kLength, 0.5);
    ASSERT_OK(expected->ValidateFull());
    const ArraySpan span(*expected->data());
    for (const auto& c : cases) {
      for (int64_t fail_after = 0;; ++fail_after) {
        ARROW_SCOPED_TRACE("type = ", type->ToString(), ", capacity ", c.initial_capacity,
                           " -> ", c.new_capacity, ", fail_after = ", fail_after);
        FailingMemoryPool pool;
        ASSERT_OK_AND_ASSIGN(auto builder, MakeBuilder(type, &pool));
        if (c.initial_capacity > 0) {
          ASSERT_OK(builder->Resize(c.initial_capacity));
          ASSERT_OK(builder->AppendArraySlice(span, 0, c.initial_length));
        }
        pool.FailAfter(fail_after);
        const Status status = builder->Resize(c.new_capacity);
        const bool failed = pool.failed();
        pool.FailAfter(-1);
        if (!failed) {
          ASSERT_OK(status);
          break;
        }
        ASSERT_RAISES(OutOfMemory, status);
        ASSERT_EQ(builder->length(), c.initial_length);
        if (c.new_capacity > c.initial_capacity) {
          ASSERT_EQ(builder->capacity(), c.initial_capacity);
        }

        // Fill the reported capacity, which appends without growing, then keep
        // appending
        const int64_t capacity = builder->capacity();
        ASSERT_OK(builder->AppendArraySlice(span, c.initial_length,
                                            capacity - c.initial_length));
        ASSERT_OK(builder->AppendArraySlice(span, capacity, 4 * kLength - capacity));
        ASSERT_OK_AND_ASSIGN(auto actual, builder->Finish());
        ASSERT_OK(actual->ValidateFull());
        AssertArraysEqual(*expected, *actual);
      }
    }
  }
}

TEST_F(TestBuilder, RetryFailedAdaptiveIntResize) {
  FailingMemoryPool pool;
  AdaptiveIntBuilder builder(&pool);
  // Allocate the data but fail the validity bitmap
  pool.FailAfter(1);
  ASSERT_RAISES(OutOfMemory, builder.Resize(1024));
  // The retry reuses the data and only allocates the bitmap
  pool.FailAfter(1);
  ASSERT_OK(builder.Resize(1024));
  pool.FailAfter(-1);

  ASSERT_OK(builder.Append(1));
  ASSERT_OK(builder.AppendNull());
  ASSERT_OK(builder.Append(300));
  ASSERT_OK_AND_ASSIGN(auto actual, builder.Finish());
  ASSERT_OK(actual->ValidateFull());
  AssertArraysEqual(*ArrayFromJSON(int16(), "[1, null, 300]"), *actual);
}

TEST_F(TestBuilder, FailedAdaptiveIntWideningKeepsValues) {
  FailingMemoryPool pool;
  AdaptiveIntBuilder builder(&pool);
  ASSERT_OK(builder.Resize(32));
  const std::vector<int64_t> values = {1, 2, 300};
  ASSERT_OK(builder.AppendValues(values.data(), 2));
  // Grow the data but fail the validity bitmap, which keeps the capacity
  pool.FailAfter(1);
  ASSERT_RAISES(OutOfMemory, builder.Resize(1024));
  ASSERT_EQ(builder.capacity(), 32);
  // Appending 300 widens the values from int8 to int16, which resizes the data
  pool.FailAfter(0);
  ASSERT_RAISES(OutOfMemory, builder.AppendValues(values.data() + 2, 1));
  pool.FailAfter(-1);
  ASSERT_EQ(builder.length(), 2);

  ASSERT_OK(builder.AppendValues(values.data() + 2, 1));
  ASSERT_EQ(builder.capacity(), 32);
  ASSERT_OK_AND_ASSIGN(auto actual, builder.Finish());
  ASSERT_OK(actual->ValidateFull());
  AssertArraysEqual(*ArrayFromJSON(int16(), "[1, 2, 300]"), *actual);
}

namespace {

// Adaptive integer builders keep appended values pending and commit them 1024 at a
// time. Leaves 1023 pending values, one of which needs 16 bits, then fails each
// allocation of the commit that Append(), AppendNull() or AppendEmptyValue() starts.
template <typename BuilderType>
void CheckFailedAdaptiveIntCommit(const std::shared_ptr<DataType>& type) {
  constexpr int kNumPending = 1024;
  std::string pending_json = "300";
  for (int i = 1; i < kNumPending - 1; ++i) {
    pending_json += ", 1";
  }
  const std::string appended_json[] = {"2", "null", "0"};
  for (int kind = 0; kind < 3; ++kind) {
    ARROW_SCOPED_TRACE("appending ", appended_json[kind]);
    auto append = [kind](BuilderType* builder) {
      switch (kind) {
        case 0:
          return builder->Append(2);
        case 1:
          return builder->AppendNull();
        default:
          return builder->AppendEmptyValue();
      }
    };
    const auto expected =
        ArrayFromJSON(type, "[" + pending_json + ", " + appended_json[kind] + ", 3]");
    for (int64_t fail_after = 0;; ++fail_after) {
      ARROW_SCOPED_TRACE("fail_after = ", fail_after);
      FailingMemoryPool pool;
      BuilderType builder(&pool);
      ASSERT_OK(builder.Append(300));
      for (int i = 1; i < kNumPending - 1; ++i) {
        ASSERT_OK(builder.Append(1));
      }
      pool.FailAfter(fail_after);
      const Status status = append(&builder);
      const bool failed = pool.failed();
      pool.FailAfter(-1);
      if (!failed) {
        ASSERT_OK(status);
        break;
      }
      ASSERT_RAISES(OutOfMemory, status);
      ASSERT_EQ(builder.length(), kNumPending - 1);
      ASSERT_EQ(builder.null_count(), 0);

      ASSERT_OK(append(&builder));
      ASSERT_OK(builder.Append(3));
      ASSERT_OK_AND_ASSIGN(auto actual, builder.Finish());
      ASSERT_OK(actual->ValidateFull());
      AssertArraysEqual(*expected, *actual);
    }
  }
}

}  // namespace

TEST_F(TestBuilder, FailedAdaptiveIntCommitKeepsPendingValues) {
  CheckFailedAdaptiveIntCommit<AdaptiveIntBuilder>(int16());
  CheckFailedAdaptiveIntCommit<AdaptiveUIntBuilder>(uint16());
}

template <typename Attrs>
class TestPrimitiveBuilder : public TestBuilder {
 public:
  typedef Attrs TestAttrs;
  typedef typename Attrs::ArrayType ArrayType;
  typedef typename Attrs::BuilderType BuilderType;
  typedef typename Attrs::T CType;
  typedef typename Attrs::Type Type;

  virtual void SetUp() {
    TestBuilder::SetUp();

    type_ = Attrs::type();

    std::unique_ptr<ArrayBuilder> tmp;
    ASSERT_OK(MakeBuilder(pool_, type_, &tmp));
    builder_.reset(checked_cast<BuilderType*>(tmp.release()));

    ASSERT_OK(MakeBuilder(pool_, type_, &tmp));
    builder_nn_.reset(checked_cast<BuilderType*>(tmp.release()));
  }

  void RandomData(int64_t N, double pct_null = 0.1) {
    Attrs::draw(N, &draws_);

    valid_bytes_.resize(static_cast<size_t>(N));
    random_null_bytes(N, pct_null, valid_bytes_.data());
  }

  void Check(const std::unique_ptr<BuilderType>& builder, bool nullable) {
    int64_t size = builder->length();
    auto ex_data = Buffer::Wrap(draws_.data(), size);

    std::shared_ptr<Buffer> ex_null_bitmap;
    int64_t ex_null_count = 0;

    if (nullable) {
      ASSERT_OK_AND_ASSIGN(ex_null_bitmap, internal::BytesToBits(valid_bytes_));
      ex_null_count = CountNulls(valid_bytes_);
    } else {
      ex_null_bitmap = nullptr;
    }

    auto expected =
        std::make_shared<ArrayType>(size, ex_data, ex_null_bitmap, ex_null_count);

    std::shared_ptr<Array> out;
    FinishAndCheckPadding(builder.get(), &out);

    std::shared_ptr<ArrayType> result = checked_pointer_cast<ArrayType>(out);

    // Builder is now reset
    ASSERT_EQ(0, builder->length());
    ASSERT_EQ(0, builder->capacity());
    ASSERT_EQ(0, builder->null_count());

    ASSERT_EQ(ex_null_count, result->null_count());
    ASSERT_TRUE(result->Equals(*expected));
  }

  void FlipValue(CType* ptr) {
    auto byteptr = reinterpret_cast<uint8_t*>(ptr);
    *byteptr = static_cast<uint8_t>(~*byteptr);
  }

 protected:
  std::unique_ptr<BuilderType> builder_;
  std::unique_ptr<BuilderType> builder_nn_;

  std::vector<CType> draws_;
  std::vector<uint8_t> valid_bytes_;
};

/// \brief uint8_t isn't a valid template parameter to uniform_int_distribution, so
/// we use SampleType to determine which kind of integer to use to sample.
template <typename T, typename = enable_if_t<std::is_integral<T>::value, T>>
struct UniformIntSampleType {
  using type = T;
};

template <>
struct UniformIntSampleType<uint8_t> {
  using type = uint16_t;
};

template <>
struct UniformIntSampleType<int8_t> {
  using type = int16_t;
};

#define PTYPE_DECL(CapType, c_type)     \
  typedef CapType##Array ArrayType;     \
  typedef CapType##Builder BuilderType; \
  typedef CapType##Type Type;           \
  typedef c_type T;                     \
                                        \
  static std::shared_ptr<DataType> type() { return std::make_shared<Type>(); }

#define PINT_DECL(CapType, c_type)                                                     \
  struct P##CapType {                                                                  \
    PTYPE_DECL(CapType, c_type)                                                        \
    static void draw(int64_t N, std::vector<T>* draws) {                               \
      using sample_type = typename UniformIntSampleType<c_type>::type;                 \
      const T lower = std::numeric_limits<T>::min();                                   \
      const T upper = std::numeric_limits<T>::max();                                   \
      randint(N, static_cast<sample_type>(lower), static_cast<sample_type>(upper),     \
              draws);                                                                  \
    }                                                                                  \
    static T Modify(T inp) { return inp / 2; }                                         \
    typedef                                                                            \
        typename std::conditional<std::is_unsigned<T>::value, uint64_t, int64_t>::type \
            ConversionType;                                                            \
  }

#define PFLOAT_DECL(CapType, c_type, LOWER, UPPER)       \
  struct P##CapType {                                    \
    PTYPE_DECL(CapType, c_type)                          \
    static void draw(int64_t N, std::vector<T>* draws) { \
      random_real(N, 0, LOWER, UPPER, draws);            \
    }                                                    \
    static T Modify(T inp) { return inp / 2; }           \
    typedef double ConversionType;                       \
  }

PINT_DECL(UInt8, uint8_t);
PINT_DECL(UInt16, uint16_t);
PINT_DECL(UInt32, uint32_t);
PINT_DECL(UInt64, uint64_t);

PINT_DECL(Int8, int8_t);
PINT_DECL(Int16, int16_t);
PINT_DECL(Int32, int32_t);
PINT_DECL(Int64, int64_t);

PFLOAT_DECL(Float, float, -1000.0f, 1000.0f);
PFLOAT_DECL(Double, double, -1000.0, 1000.0);

struct PBoolean {
  PTYPE_DECL(Boolean, uint8_t)
  static T Modify(T inp) { return !inp; }
  typedef int64_t ConversionType;
};

struct PDayTimeInterval {
  using DayMilliseconds = DayTimeIntervalType::DayMilliseconds;
  PTYPE_DECL(DayTimeInterval, DayMilliseconds);
  static void draw(int64_t N, std::vector<T>* draws) { return rand_day_millis(N, draws); }

  static DayMilliseconds Modify(DayMilliseconds inp) {
    inp.days /= 2;
    return inp;
  }
  typedef DayMilliseconds ConversionType;
};

struct PMonthDayNanoInterval {
  using MonthDayNanos = MonthDayNanoIntervalType::MonthDayNanos;
  PTYPE_DECL(MonthDayNanoInterval, MonthDayNanos);
  static void draw(int64_t N, std::vector<T>* draws) {
    return rand_month_day_nanos(N, draws);
  }
  static MonthDayNanos Modify(MonthDayNanos inp) {
    inp.days /= 2;
    return inp;
  }
  typedef MonthDayNanos ConversionType;
};

template <>
void TestPrimitiveBuilder<PBoolean>::RandomData(int64_t N, double pct_null) {
  draws_.resize(static_cast<size_t>(N));
  valid_bytes_.resize(static_cast<size_t>(N));

  random_null_bytes(N, 0.5, draws_.data());
  random_null_bytes(N, pct_null, valid_bytes_.data());
}

template <>
void TestPrimitiveBuilder<PBoolean>::FlipValue(CType* ptr) {
  *ptr = !*ptr;
}

template <>
void TestPrimitiveBuilder<PBoolean>::Check(const std::unique_ptr<BooleanBuilder>& builder,
                                           bool nullable) {
  const int64_t size = builder->length();

  // Build expected result array
  std::shared_ptr<Buffer> ex_data;
  std::shared_ptr<Buffer> ex_null_bitmap;
  int64_t ex_null_count = 0;

  ASSERT_OK_AND_ASSIGN(ex_data, internal::BytesToBits(draws_));
  if (nullable) {
    ASSERT_OK_AND_ASSIGN(ex_null_bitmap, internal::BytesToBits(valid_bytes_));
    ex_null_count = CountNulls(valid_bytes_);
  } else {
    ex_null_bitmap = nullptr;
  }
  auto expected =
      std::make_shared<BooleanArray>(size, ex_data, ex_null_bitmap, ex_null_count);
  ASSERT_EQ(size, expected->length());

  // Finish builder and check result array
  std::shared_ptr<Array> out;
  FinishAndCheckPadding(builder.get(), &out);

  std::shared_ptr<BooleanArray> result = checked_pointer_cast<BooleanArray>(out);

  ASSERT_EQ(ex_null_count, result->null_count());
  ASSERT_EQ(size, result->length());

  for (int64_t i = 0; i < size; ++i) {
    if (nullable) {
      ASSERT_EQ(valid_bytes_[i] == 0, result->IsNull(i)) << i;
    } else {
      ASSERT_FALSE(result->IsNull(i));
    }
    if (!result->IsNull(i)) {
      bool actual = bit_util::GetBit(result->values()->data(), i);
      ASSERT_EQ(draws_[i] != 0, actual) << i;
    }
  }
  AssertArraysEqual(*result, *expected);

  // buffers are correctly sized
  if (result->data()->buffers[0]) {
    ASSERT_EQ(result->data()->buffers[0]->size(), bit_util::BytesForBits(size));
  } else {
    ASSERT_EQ(result->data()->null_count, 0);
  }
  ASSERT_EQ(result->data()->buffers[1]->size(), bit_util::BytesForBits(size));

  // Builder is now reset
  ASSERT_EQ(0, builder->length());
  ASSERT_EQ(0, builder->capacity());
  ASSERT_EQ(0, builder->null_count());
}

TEST(TestBooleanArray, TrueCountFalseCount) {
  random::RandomArrayGenerator rng(/*seed=*/0);

  const int64_t length = 10000;
  auto arr = rng.Boolean(length, /*true_probability=*/0.5, /*null_probability=*/0.1);

  auto CheckArray = [&](const BooleanArray& values) {
    int64_t expected_false = 0;
    int64_t expected_true = 0;
    for (int64_t i = 0; i < values.length(); ++i) {
      if (values.IsValid(i)) {
        if (values.Value(i)) {
          ++expected_true;
        } else {
          ++expected_false;
        }
      }
    }
    ASSERT_EQ(values.true_count(), expected_true);
    ASSERT_EQ(values.false_count(), expected_false);
  };

  CheckArray(checked_cast<const BooleanArray&>(*arr));
  CheckArray(checked_cast<const BooleanArray&>(*arr->Slice(5)));
  CheckArray(checked_cast<const BooleanArray&>(*arr->Slice(0, 0)));

  // GH-41016 true_count() with array without validity buffer with null_count of -1
  auto arr_unknown_null_count = ArrayFromJSON(boolean(), "[true, false, true]");
  arr_unknown_null_count->data()->null_count = kUnknownNullCount;
  ASSERT_EQ(arr_unknown_null_count->data()->null_count.load(), -1);
  ASSERT_EQ(arr_unknown_null_count->null_bitmap(), nullptr);
  ASSERT_EQ(checked_pointer_cast<BooleanArray>(arr_unknown_null_count)->true_count(), 2);
}

TEST(TestPrimitiveAdHoc, TestType) {
  Int8Builder i8(default_memory_pool());
  ASSERT_TRUE(i8.type()->Equals(int8()));

  DictionaryBuilder<Int8Type> d_i8(utf8());
  ASSERT_TRUE(d_i8.type()->Equals(dictionary(int8(), utf8())));

  Dictionary32Builder<Int8Type> d32_i8(utf8());
  ASSERT_TRUE(d32_i8.type()->Equals(dictionary(int32(), utf8())));
}

TEST(NumericBuilderAccessors, TestSettersGetters) {
  int64_t datum = 42;
  int64_t new_datum = 43;
  NumericBuilder<Int64Type> builder(int64(), default_memory_pool());

  builder.Reset();
  ASSERT_OK(builder.Append(datum));
  ASSERT_EQ(builder.GetValue(0), datum);

  // Now update the value.
  builder[0] = new_datum;

  ASSERT_EQ(builder.GetValue(0), new_datum);
  ASSERT_EQ(((const NumericBuilder<Int64Type>&)builder)[0], new_datum);
}

typedef ::testing::Types<PBoolean, PUInt8, PUInt16, PUInt32, PUInt64, PInt8, PInt16,
                         PInt32, PInt64, PFloat, PDouble, PDayTimeInterval,
                         PMonthDayNanoInterval>
    Primitives;

TYPED_TEST_SUITE(TestPrimitiveBuilder, Primitives);

TYPED_TEST(TestPrimitiveBuilder, TestInit) {
  ASSERT_OK(this->builder_->Reserve(1000));
  ASSERT_EQ(1000, this->builder_->capacity());

  // Small upsize => should overallocate
  ASSERT_OK(this->builder_->Reserve(1200));
  ASSERT_GE(2000, this->builder_->capacity());

  // Large upsize => should allocate exactly
  ASSERT_OK(this->builder_->Reserve(32768));
  ASSERT_EQ(32768, this->builder_->capacity());

  // unsure if this should go in all builder classes
  ASSERT_EQ(0, this->builder_->num_children());
}

TYPED_TEST(TestPrimitiveBuilder, TestAppendNull) {
  int64_t size = 1000;
  for (int64_t i = 0; i < size; ++i) {
    ASSERT_OK(this->builder_->AppendNull());
    ASSERT_EQ(i + 1, this->builder_->null_count());
  }

  std::shared_ptr<Array> out;
  FinishAndCheckPadding(this->builder_.get(), &out);
  auto result = checked_pointer_cast<typename TypeParam::ArrayType>(out);

  for (int64_t i = 0; i < size; ++i) {
    ASSERT_TRUE(result->IsNull(i)) << i;
  }

  for (auto buffer : result->data()->buffers) {
    for (int64_t i = 0; i < buffer->capacity(); i++) {
      // Validates current implementation, algorithms shouldn't rely on this
      ASSERT_EQ(0, *(buffer->data() + i)) << i;
    }
  }
}

TYPED_TEST(TestPrimitiveBuilder, TestAppendOptional) {
  int64_t size = 1000;
  for (int64_t i = 0; i < size; ++i) {
    ASSERT_OK(this->builder_->AppendOrNull(std::nullopt));
    ASSERT_EQ(i + 1, this->builder_->null_count());
  }

  std::shared_ptr<Array> out;
  FinishAndCheckPadding(this->builder_.get(), &out);
  auto result = checked_pointer_cast<typename TypeParam::ArrayType>(out);

  for (int64_t i = 0; i < size; ++i) {
    ASSERT_TRUE(result->IsNull(i)) << i;
  }
}

TYPED_TEST(TestPrimitiveBuilder, TestAppendNulls) {
  const int64_t size = 10;
  ASSERT_OK(this->builder_->AppendNulls(size));
  ASSERT_EQ(size, this->builder_->null_count());

  std::shared_ptr<Array> result;
  FinishAndCheckPadding(this->builder_.get(), &result);

  for (int64_t i = 0; i < size; ++i) {
    ASSERT_FALSE(result->IsValid(i));
  }

  for (auto buffer : result->data()->buffers) {
    for (int64_t i = 0; i < buffer->capacity(); i++) {
      // Validates current implementation, algorithms shouldn't rely on this
      ASSERT_EQ(0, *(buffer->data() + i)) << i;
    }
  }
}

TYPED_TEST(TestPrimitiveBuilder, TestAppendEmptyValue) {
  ASSERT_OK(this->builder_->AppendNull());
  ASSERT_OK(this->builder_->AppendEmptyValue());
  ASSERT_OK(this->builder_->AppendNulls(2));
  ASSERT_OK(this->builder_->AppendEmptyValues(2));

  std::shared_ptr<Array> out;
  FinishAndCheckPadding(this->builder_.get(), &out);
  ASSERT_OK(out->ValidateFull());

  auto result = checked_pointer_cast<typename TypeParam::ArrayType>(out);
  ASSERT_EQ(result->length(), 6);
  ASSERT_EQ(result->null_count(), 3);

  ASSERT_TRUE(result->IsNull(0));
  ASSERT_FALSE(result->IsNull(1));
  ASSERT_TRUE(result->IsNull(2));
  ASSERT_TRUE(result->IsNull(3));
  ASSERT_FALSE(result->IsNull(4));
  ASSERT_FALSE(result->IsNull(5));

  // implementation detail: the value slots are 0-initialized
  for (int64_t i = 0; i < result->length(); ++i) {
    typename TestFixture::CType t{};
    ASSERT_EQ(result->Value(i), t);
  }
}

TYPED_TEST(TestPrimitiveBuilder, TestArrayDtorDealloc) {
  typedef typename TestFixture::CType T;

  int64_t size = 1000;

  std::vector<T>& draws = this->draws_;
  std::vector<uint8_t>& valid_bytes = this->valid_bytes_;

  int64_t memory_before = this->pool_->bytes_allocated();

  this->RandomData(size);
  ASSERT_OK(this->builder_->Reserve(size));

  int64_t i;
  for (i = 0; i < size; ++i) {
    if (valid_bytes[i] > 0) {
      ASSERT_OK(this->builder_->Append(draws[i]));
    } else {
      ASSERT_OK(this->builder_->AppendNull());
    }
  }

  do {
    std::shared_ptr<Array> result;
    FinishAndCheckPadding(this->builder_.get(), &result);
  } while (false);

  ASSERT_EQ(memory_before, this->pool_->bytes_allocated());
}

TYPED_TEST(TestPrimitiveBuilder, Equality) {
  typedef typename TestFixture::CType T;

  const int64_t size = 1000;
  this->RandomData(size);
  std::vector<T>& draws = this->draws_;
  std::vector<uint8_t>& valid_bytes = this->valid_bytes_;
  std::shared_ptr<Array> array, equal_array, unequal_array;
  auto builder = this->builder_.get();
  ASSERT_OK(MakeArray(valid_bytes, draws, size, builder, &array));
  ASSERT_OK(MakeArray(valid_bytes, draws, size, builder, &equal_array));

  // Make the not equal array by negating the first valid element with itself.
  const auto first_valid = std::find_if(valid_bytes.begin(), valid_bytes.end(),
                                        [](uint8_t valid) { return valid > 0; });
  const int64_t first_valid_idx = std::distance(valid_bytes.begin(), first_valid);
  // This should be true with a very high probability, but might introduce flakiness
  ASSERT_LT(first_valid_idx, size - 1);
  this->FlipValue(&draws[first_valid_idx]);
  ASSERT_OK(MakeArray(valid_bytes, draws, size, builder, &unequal_array));

  // test normal equality
  EXPECT_TRUE(array->Equals(array));
  EXPECT_TRUE(array->Equals(equal_array));
  EXPECT_TRUE(equal_array->Equals(array));
  EXPECT_FALSE(equal_array->Equals(unequal_array));
  EXPECT_FALSE(unequal_array->Equals(equal_array));

  // Test range equality
  EXPECT_FALSE(array->RangeEquals(0, first_valid_idx + 1, 0, unequal_array));
  EXPECT_FALSE(array->RangeEquals(first_valid_idx, size, first_valid_idx, unequal_array));
  EXPECT_TRUE(array->RangeEquals(0, first_valid_idx, 0, unequal_array));
  EXPECT_TRUE(
      array->RangeEquals(first_valid_idx + 1, size, first_valid_idx + 1, unequal_array));
}

TYPED_TEST(TestPrimitiveBuilder, SliceEquality) {
  typedef typename TestFixture::CType T;

  const int64_t size = 1000;
  this->RandomData(size);
  std::vector<T>& draws = this->draws_;
  std::vector<uint8_t>& valid_bytes = this->valid_bytes_;
  auto builder = this->builder_.get();

  std::shared_ptr<Array> array;
  ASSERT_OK(MakeArray(valid_bytes, draws, size, builder, &array));

  std::shared_ptr<Array> slice, slice2;

  slice = array->Slice(5);
  slice2 = array->Slice(5);
  ASSERT_EQ(size - 5, slice->length());

  ASSERT_TRUE(slice->Equals(slice2));
  ASSERT_TRUE(array->RangeEquals(5, array->length(), 0, slice));

  // Chained slices
  slice2 = array->Slice(2)->Slice(3);
  ASSERT_TRUE(slice->Equals(slice2));

  slice = array->Slice(5, 10);
  slice2 = array->Slice(5, 10);
  ASSERT_EQ(10, slice->length());

  ASSERT_TRUE(slice->Equals(slice2));
  ASSERT_TRUE(array->RangeEquals(5, 15, 0, slice));
}

TYPED_TEST(TestPrimitiveBuilder, TestAppendScalar) {
  typedef typename TestFixture::CType T;

  const int64_t size = 10000;

  std::vector<T>& draws = this->draws_;
  std::vector<uint8_t>& valid_bytes = this->valid_bytes_;

  this->RandomData(size);

  ASSERT_OK(this->builder_->Reserve(1000));
  ASSERT_OK(this->builder_nn_->Reserve(1000));

  int64_t null_count = 0;
  // Append the first 1000
  for (size_t i = 0; i < 1000; ++i) {
    if (valid_bytes[i] > 0) {
      ASSERT_OK(this->builder_->Append(draws[i]));
    } else {
      ASSERT_OK(this->builder_->AppendNull());
      ++null_count;
    }
    ASSERT_OK(this->builder_nn_->Append(draws[i]));
  }

  ASSERT_EQ(null_count, this->builder_->null_count());

  ASSERT_EQ(1000, this->builder_->length());
  ASSERT_EQ(1000, this->builder_->capacity());

  ASSERT_EQ(1000, this->builder_nn_->length());
  ASSERT_EQ(1000, this->builder_nn_->capacity());

  ASSERT_OK(this->builder_->Reserve(size - 1000));
  ASSERT_OK(this->builder_nn_->Reserve(size - 1000));

  // Append the next 9000
  for (size_t i = 1000; i < size; ++i) {
    if (valid_bytes[i] > 0) {
      ASSERT_OK(this->builder_->Append(draws[i]));
    } else {
      ASSERT_OK(this->builder_->AppendNull());
    }
    ASSERT_OK(this->builder_nn_->Append(draws[i]));
  }

  ASSERT_EQ(size, this->builder_->length());
  ASSERT_GE(size, this->builder_->capacity());

  ASSERT_EQ(size, this->builder_nn_->length());
  ASSERT_GE(size, this->builder_nn_->capacity());

  this->Check(this->builder_, true);
  this->Check(this->builder_nn_, false);
}

TYPED_TEST(TestPrimitiveBuilder, TestAppendValues) {
  typedef typename TestFixture::CType T;

  int64_t size = 10000;
  this->RandomData(size);

  std::vector<T>& draws = this->draws_;
  std::vector<uint8_t>& valid_bytes = this->valid_bytes_;

  // first slug
  int64_t K = 1000;

  ASSERT_OK(this->builder_->AppendValues(draws.data(), K, valid_bytes.data()));
  ASSERT_OK(this->builder_nn_->AppendValues(draws.data(), K));

  ASSERT_EQ(1000, this->builder_->length());
  ASSERT_EQ(1000, this->builder_->capacity());

  ASSERT_EQ(1000, this->builder_nn_->length());
  ASSERT_EQ(1000, this->builder_nn_->capacity());

  // Append the next 9000
  ASSERT_OK(
      this->builder_->AppendValues(draws.data() + K, size - K, valid_bytes.data() + K));
  ASSERT_OK(this->builder_nn_->AppendValues(draws.data() + K, size - K));

  ASSERT_EQ(size, this->builder_->length());
  ASSERT_GE(size, this->builder_->capacity());

  ASSERT_EQ(size, this->builder_nn_->length());
  ASSERT_GE(size, this->builder_nn_->capacity());

  this->Check(this->builder_, true);
  this->Check(this->builder_nn_, false);
}

TYPED_TEST(TestPrimitiveBuilder, TestTypedFinish) {
  typedef typename TestFixture::CType T;

  int64_t size = 1000;
  this->RandomData(size);

  std::vector<T>& draws = this->draws_;
  std::vector<uint8_t>& valid_bytes = this->valid_bytes_;

  ASSERT_OK(this->builder_->AppendValues(draws.data(), size, valid_bytes.data()));
  std::shared_ptr<Array> result_untyped;
  ASSERT_OK(this->builder_->Finish(&result_untyped));

  ASSERT_OK(this->builder_->AppendValues(draws.data(), size, valid_bytes.data()));
  std::shared_ptr<typename TestFixture::ArrayType> result;
  ASSERT_OK(this->builder_->Finish(&result));

  AssertArraysEqual(*result_untyped, *result);
}

TYPED_TEST(TestPrimitiveBuilder, TestAppendValuesIter) {
  int64_t size = 10000;
  this->RandomData(size);

  ASSERT_OK(this->builder_->AppendValues(this->draws_.begin(), this->draws_.end(),
                                         this->valid_bytes_.begin()));
  ASSERT_OK(this->builder_nn_->AppendValues(this->draws_.begin(), this->draws_.end()));

  ASSERT_EQ(size, this->builder_->length());
  ASSERT_GE(size, this->builder_->capacity());

  this->Check(this->builder_, true);
  this->Check(this->builder_nn_, false);
}

TYPED_TEST(TestPrimitiveBuilder, TestAppendValuesIterNullValid) {
  int64_t size = 10000;
  this->RandomData(size);

  ASSERT_OK(this->builder_nn_->AppendValues(this->draws_.begin(),
                                            this->draws_.begin() + size / 2,
                                            static_cast<uint8_t*>(nullptr)));

  ASSERT_GE(size / 2, this->builder_nn_->capacity());

  ASSERT_OK(this->builder_nn_->AppendValues(this->draws_.begin() + size / 2,
                                            this->draws_.end(),
                                            static_cast<uint64_t*>(nullptr)));

  this->Check(this->builder_nn_, false);
}

TYPED_TEST(TestPrimitiveBuilder, TestAppendValuesLazyIter) {
  typedef typename TestFixture::CType T;

  int64_t size = 10000;
  this->RandomData(size);

  auto& draws = this->draws_;
  auto& valid_bytes = this->valid_bytes_;

  auto halve = [&draws](int64_t index) {
    return TestFixture::TestAttrs::Modify(draws[index]);
  };
  auto lazy_iter = internal::MakeLazyRange(halve, size);

  ASSERT_OK(this->builder_->AppendValues(lazy_iter.begin(), lazy_iter.end(),
                                         valid_bytes.begin()));

  std::vector<T> halved;
  transform(draws.begin(), draws.end(), back_inserter(halved),
            [](T in) { return TestFixture::TestAttrs::Modify(in); });

  std::shared_ptr<Array> result;
  FinishAndCheckPadding(this->builder_.get(), &result);

  std::shared_ptr<Array> expected;
  ASSERT_OK(
      this->builder_->AppendValues(halved.data(), halved.size(), valid_bytes.data()));
  FinishAndCheckPadding(this->builder_.get(), &expected);

  ASSERT_TRUE(expected->Equals(result));
}

TYPED_TEST(TestPrimitiveBuilder, TestAppendValuesIterConverted) {
  typedef typename TestFixture::CType T;
  // find type we can safely convert the tested values to and from
  using conversion_type = typename TestFixture::TestAttrs::ConversionType;

  int64_t size = 10000;
  this->RandomData(size);

  // append convertible values
  std::vector<conversion_type> draws_converted(this->draws_.begin(), this->draws_.end());
  std::vector<int32_t> valid_bytes_converted(this->valid_bytes_.begin(),
                                             this->valid_bytes_.end());

  auto cast_values = internal::MakeLazyRange(
      [&draws_converted](int64_t index) {
        return static_cast<T>(draws_converted[index]);
      },
      size);
  auto cast_valid = internal::MakeLazyRange(
      [&valid_bytes_converted](int64_t index) {
        return static_cast<bool>(valid_bytes_converted[index]);
      },
      size);

  ASSERT_OK(this->builder_->AppendValues(cast_values.begin(), cast_values.end(),
                                         cast_valid.begin()));
  ASSERT_OK(this->builder_nn_->AppendValues(cast_values.begin(), cast_values.end()));

  ASSERT_EQ(size, this->builder_->length());
  ASSERT_GE(size, this->builder_->capacity());

  ASSERT_EQ(size, this->builder_->length());
  ASSERT_GE(size, this->builder_->capacity());

  this->Check(this->builder_, true);
  this->Check(this->builder_nn_, false);
}

TYPED_TEST(TestPrimitiveBuilder, TestZeroPadded) {
  typedef typename TestFixture::CType T;

  int64_t size = 10000;
  this->RandomData(size);

  std::vector<T>& draws = this->draws_;
  std::vector<uint8_t>& valid_bytes = this->valid_bytes_;

  // first slug
  int64_t K = 1000;

  ASSERT_OK(this->builder_->AppendValues(draws.data(), K, valid_bytes.data()));

  std::shared_ptr<Array> out;
  FinishAndCheckPadding(this->builder_.get(), &out);
}

TYPED_TEST(TestPrimitiveBuilder, TestAppendValuesStdBool) {
  // ARROW-1383
  typedef typename TestFixture::CType T;

  int64_t size = 10000;
  this->RandomData(size);

  std::vector<T>& draws = this->draws_;

  std::vector<bool> is_valid;

  // first slug
  int64_t K = 1000;

  for (int64_t i = 0; i < K; ++i) {
    is_valid.push_back(this->valid_bytes_[i] != 0);
  }
  ASSERT_OK(this->builder_->AppendValues(draws.data(), K, is_valid));
  ASSERT_OK(this->builder_nn_->AppendValues(draws.data(), K));

  ASSERT_EQ(1000, this->builder_->length());
  ASSERT_EQ(1000, this->builder_->capacity());
  ASSERT_EQ(1000, this->builder_nn_->length());
  ASSERT_EQ(1000, this->builder_nn_->capacity());

  // Append the next 9000
  is_valid.clear();
  std::vector<T> partial_draws;
  for (int64_t i = K; i < size; ++i) {
    partial_draws.push_back(draws[i]);
    is_valid.push_back(this->valid_bytes_[i] != 0);
  }

  ASSERT_OK(this->builder_->AppendValues(partial_draws, is_valid));
  ASSERT_OK(this->builder_nn_->AppendValues(partial_draws));

  ASSERT_EQ(size, this->builder_->length());
  ASSERT_GE(size, this->builder_->capacity());

  ASSERT_EQ(size, this->builder_nn_->length());
  ASSERT_GE(size, this->builder_->capacity());

  this->Check(this->builder_, true);
  this->Check(this->builder_nn_, false);
}

TYPED_TEST(TestPrimitiveBuilder, TestResize) {
  int64_t cap = kMinBuilderCapacity * 2;

  ASSERT_OK(this->builder_->Reserve(cap));
  ASSERT_EQ(cap, this->builder_->capacity());
}

TYPED_TEST(TestPrimitiveBuilder, TestReserve) {
  ASSERT_OK(this->builder_->Reserve(10));
  ASSERT_EQ(0, this->builder_->length());
  ASSERT_EQ(kMinBuilderCapacity, this->builder_->capacity());

  ASSERT_OK(this->builder_->Reserve(100));
  ASSERT_EQ(0, this->builder_->length());
  ASSERT_GE(100, this->builder_->capacity());
  ASSERT_OK(this->builder_->AppendEmptyValues(100));
  ASSERT_EQ(100, this->builder_->length());
  ASSERT_GE(100, this->builder_->capacity());

  ASSERT_RAISES(Invalid, this->builder_->Resize(1));
}

TEST(TestBooleanBuilder, AppendNullsAdvanceBuilder) {
  BooleanBuilder builder;

  std::vector<uint8_t> values = {1, 0, 0, 1};
  std::vector<uint8_t> is_valid = {1, 1, 0, 1};

  std::shared_ptr<Array> arr;
  ASSERT_OK(builder.AppendValues(values.data(), 2));
  ASSERT_OK(builder.AppendNulls(1));
  ASSERT_OK(builder.AppendValues(values.data() + 3, 1));
  ASSERT_OK(builder.Finish(&arr));

  ASSERT_EQ(1, arr->null_count());

  const auto& barr = static_cast<const BooleanArray&>(*arr);
  ASSERT_TRUE(barr.Value(0));
  ASSERT_FALSE(barr.Value(1));
  ASSERT_TRUE(barr.IsNull(2));
  ASSERT_TRUE(barr.Value(3));
}

TEST(TestBooleanBuilder, TestStdBoolVectorAppend) {
  BooleanBuilder builder;
  BooleanBuilder builder_nn;

  std::vector<bool> values, is_valid;

  const int length = 10000;
  random_is_valid(length, 0.5, &values);
  random_is_valid(length, 0.1, &is_valid);

  const int chunksize = 1000;
  for (int chunk = 0; chunk < length / chunksize; ++chunk) {
    std::vector<bool> chunk_values, chunk_is_valid;
    for (int i = chunk * chunksize; i < (chunk + 1) * chunksize; ++i) {
      chunk_values.push_back(values[i]);
      chunk_is_valid.push_back(is_valid[i]);
    }
    ASSERT_OK(builder.AppendValues(chunk_values, chunk_is_valid));
    ASSERT_OK(builder_nn.AppendValues(chunk_values));
  }

  std::shared_ptr<Array> result, result_nn;
  ASSERT_OK(builder.Finish(&result));
  ASSERT_OK(builder_nn.Finish(&result_nn));

  const auto& arr = checked_cast<const BooleanArray&>(*result);
  const auto& arr_nn = checked_cast<const BooleanArray&>(*result_nn);
  for (int i = 0; i < length; ++i) {
    if (is_valid[i]) {
      ASSERT_FALSE(arr.IsNull(i));
      ASSERT_EQ(values[i], arr.Value(i));
    } else {
      ASSERT_TRUE(arr.IsNull(i));
    }
    ASSERT_EQ(values[i], arr_nn.Value(i));
  }
}

template <typename TYPE>
void CheckApproxEquals() {
  std::shared_ptr<Array> a, b;
  std::shared_ptr<DataType> type = TypeTraits<TYPE>::type_singleton();

  ArrayFromVector<TYPE>(type, {true, false}, {0.5, 1.0}, &a);
  ArrayFromVector<TYPE>(type, {true, false}, {0.5000001f, 2.0}, &b);
  ASSERT_TRUE(a->ApproxEquals(b));
  ASSERT_TRUE(b->ApproxEquals(a));
  for (bool nans_equal : {false, true}) {
    for (bool signed_zeros_equal : {false, true}) {
      auto opts =
          EqualOptions().nans_equal(nans_equal).signed_zeros_equal(signed_zeros_equal);
      ASSERT_TRUE(a->ApproxEquals(b, opts));
      ASSERT_TRUE(b->ApproxEquals(a, opts));
    }
  }

  // Default tolerance too small
  ArrayFromVector<TYPE>(type, {true, false}, {0.5001f, 2.0}, &b);
  ASSERT_FALSE(a->ApproxEquals(b));
  ASSERT_FALSE(b->ApproxEquals(a));
  ASSERT_TRUE(a->ApproxEquals(b, EqualOptions().atol(1e-3)));
  ASSERT_TRUE(b->ApproxEquals(a, EqualOptions().atol(1e-3)));
  for (bool nans_equal : {false, true}) {
    for (bool signed_zeros_equal : {false, true}) {
      auto opts =
          EqualOptions().nans_equal(nans_equal).signed_zeros_equal(signed_zeros_equal);
      ASSERT_FALSE(a->ApproxEquals(b, opts));
      ASSERT_FALSE(b->ApproxEquals(a, opts));
      ASSERT_TRUE(a->ApproxEquals(b, opts.atol(1e-3)));
      ASSERT_TRUE(b->ApproxEquals(a, opts.atol(1e-3)));
    }
  }

  // Values on other sides of 0
  ArrayFromVector<TYPE>(type, {true, false}, {-0.0001f, 1.0}, &a);
  ArrayFromVector<TYPE>(type, {true, false}, {0.0001f, 2.0}, &b);
  ASSERT_FALSE(a->ApproxEquals(b));
  ASSERT_FALSE(b->ApproxEquals(a));
  ASSERT_TRUE(a->ApproxEquals(b, EqualOptions().atol(1e-3)));
  ASSERT_TRUE(b->ApproxEquals(a, EqualOptions().atol(1e-3)));
  for (bool nans_equal : {false, true}) {
    for (bool signed_zeros_equal : {false, true}) {
      auto opts =
          EqualOptions().nans_equal(nans_equal).signed_zeros_equal(signed_zeros_equal);
      ASSERT_FALSE(a->ApproxEquals(b, opts));
      ASSERT_FALSE(b->ApproxEquals(a, opts));
      ASSERT_TRUE(a->ApproxEquals(b, opts.atol(1e-3)));
      ASSERT_TRUE(b->ApproxEquals(a, opts.atol(1e-3)));
    }
  }

  // Mismatching validity
  ArrayFromVector<TYPE>(type, {true, false}, {0.5, 1.0}, &a);
  ArrayFromVector<TYPE>(type, {false, false}, {0.5, 1.0}, &b);
  ASSERT_FALSE(a->ApproxEquals(b));
  ASSERT_FALSE(b->ApproxEquals(a));
  ASSERT_FALSE(a->ApproxEquals(b, EqualOptions().nans_equal(true)));
  ASSERT_FALSE(b->ApproxEquals(a, EqualOptions().nans_equal(true)));

  ArrayFromVector<TYPE>(type, {false, true}, {0.5, 1.0}, &b);
  ASSERT_FALSE(a->ApproxEquals(b));
  ASSERT_FALSE(b->ApproxEquals(a));
  ASSERT_FALSE(a->ApproxEquals(b, EqualOptions().nans_equal(true)));
  ASSERT_FALSE(b->ApproxEquals(a, EqualOptions().nans_equal(true)));
}

template <typename TYPE>
void CheckFloatApproxEqualsWithAtol() {
  using c_type = typename TYPE::c_type;
  auto type = TypeTraits<TYPE>::type_singleton();
  std::shared_ptr<Array> a, b;
  ArrayFromVector<TYPE>(type, {true}, {static_cast<c_type>(0.5)}, &a);
  ArrayFromVector<TYPE>(type, {true}, {static_cast<c_type>(0.6)}, &b);
  auto options = EqualOptions::Defaults().atol(0.2);

  ASSERT_FALSE(a->Equals(b));
  ASSERT_TRUE(a->Equals(b, options));
  ARROW_SUPPRESS_DEPRECATION_WARNING
  ASSERT_TRUE(a->Equals(b, options.use_atol(true)));
  ASSERT_FALSE(a->Equals(b, options.use_atol(false)));
  ARROW_UNSUPPRESS_DEPRECATION_WARNING
  ASSERT_TRUE(a->ApproxEquals(b, options));

  ASSERT_FALSE(a->RangeEquals(0, 1, 0, b));
  ASSERT_TRUE(a->RangeEquals(0, 1, 0, b, options));
  ARROW_SUPPRESS_DEPRECATION_WARNING
  ASSERT_TRUE(a->RangeEquals(0, 1, 0, b, options.use_atol(true)));
  ASSERT_FALSE(a->RangeEquals(0, 1, 0, b, options.use_atol(false)));
  ARROW_UNSUPPRESS_DEPRECATION_WARNING
  ASSERT_TRUE(ArrayRangeApproxEquals(*a, *b, 0, 1, 0, options));
}

template <typename TYPE>
void CheckSliceApproxEquals() {
  using T = typename TYPE::c_type;

  const int64_t kSize = 50;
  std::vector<T> draws1;
  std::vector<T> draws2;

  const uint32_t kSeed = 0;
  random_real(kSize, kSeed, 0.0, 100.0, &draws1);
  random_real(kSize, kSeed + 1, 0.0, 100.0, &draws2);

  // Make the draws equal in the sliced segment, but unequal elsewhere (to
  // catch not using the slice offset)
  for (int64_t i = 10; i < 30; ++i) {
    draws2[i] = draws1[i];
  }

  std::vector<bool> is_valid;
  random_is_valid(kSize, 0.1, &is_valid);

  std::shared_ptr<Array> array1, array2;
  ArrayFromVector<TYPE, T>(is_valid, draws1, &array1);
  ArrayFromVector<TYPE, T>(is_valid, draws2, &array2);

  std::shared_ptr<Array> slice1 = array1->Slice(10, 20);
  std::shared_ptr<Array> slice2 = array2->Slice(10, 20);

  ASSERT_TRUE(slice1->ApproxEquals(slice2));
}

template <typename ArrowType>
using NumericArgType = std::conditional_t<is_half_float_type<ArrowType>::value, Float16,
                                          typename ArrowType::c_type>;

template <typename TYPE>
void CheckFloatingNanEquality() {
  using V = NumericArgType<TYPE>;
  std::shared_ptr<Array> a, b;
  std::shared_ptr<DataType> type = TypeTraits<TYPE>::type_singleton();

  const auto nan_value = std::numeric_limits<V>::quiet_NaN();

  // NaN in a null entry
  ArrayFromVector<TYPE, V>(type, {true, false}, {V(0.5), nan_value}, &a);
  ArrayFromVector<TYPE, V>(type, {true, false}, {V(0.5), nan_value}, &b);
  ASSERT_TRUE(a->Equals(b));
  ASSERT_TRUE(b->Equals(a));
  ASSERT_TRUE(a->ApproxEquals(b));
  ASSERT_TRUE(b->ApproxEquals(a));
  ASSERT_TRUE(a->RangeEquals(b, 0, 2, 0));
  ASSERT_TRUE(b->RangeEquals(a, 0, 2, 0));
  ASSERT_TRUE(a->RangeEquals(b, 1, 2, 1));
  ASSERT_TRUE(b->RangeEquals(a, 1, 2, 1));

  // NaN in a valid entry
  ArrayFromVector<TYPE, V>(type, {false, true}, {V(0.5), nan_value}, &a);
  ArrayFromVector<TYPE, V>(type, {false, true}, {V(0.5), nan_value}, &b);
  ASSERT_FALSE(a->Equals(b));
  ASSERT_FALSE(b->Equals(a));
  ASSERT_TRUE(a->Equals(b, EqualOptions().nans_equal(true)));
  ASSERT_TRUE(b->Equals(a, EqualOptions().nans_equal(true)));
  ASSERT_FALSE(a->ApproxEquals(b));
  ASSERT_FALSE(b->ApproxEquals(a));
  ASSERT_TRUE(a->ApproxEquals(b, EqualOptions().atol(1e-5).nans_equal(true)));
  ASSERT_TRUE(b->ApproxEquals(a, EqualOptions().atol(1e-5).nans_equal(true)));
  // NaN in tested range
  ASSERT_FALSE(a->RangeEquals(b, 0, 2, 0));
  ASSERT_FALSE(b->RangeEquals(a, 0, 2, 0));
  ASSERT_FALSE(a->RangeEquals(b, 1, 2, 1));
  ASSERT_FALSE(b->RangeEquals(a, 1, 2, 1));
  // NaN not in tested range
  ASSERT_TRUE(a->RangeEquals(b, 0, 1, 0));
  ASSERT_TRUE(b->RangeEquals(a, 0, 1, 0));

  // NaN != non-NaN
  ArrayFromVector<TYPE, V>(type, {false, true}, {V(0.5), nan_value}, &a);
  ArrayFromVector<TYPE, V>(type, {false, true}, {V(0.5), V(0.0)}, &b);
  ASSERT_FALSE(a->Equals(b));
  ASSERT_FALSE(b->Equals(a));
  ASSERT_FALSE(a->Equals(b, EqualOptions().nans_equal(true)));
  ASSERT_FALSE(b->Equals(a, EqualOptions().nans_equal(true)));
  ASSERT_FALSE(a->ApproxEquals(b));
  ASSERT_FALSE(b->ApproxEquals(a));
  ASSERT_FALSE(a->ApproxEquals(b, EqualOptions().atol(1e-5).nans_equal(true)));
  ASSERT_FALSE(b->ApproxEquals(a, EqualOptions().atol(1e-5).nans_equal(true)));
  // NaN in tested range
  ASSERT_FALSE(a->RangeEquals(b, 0, 2, 0));
  ASSERT_FALSE(b->RangeEquals(a, 0, 2, 0));
  ASSERT_FALSE(a->RangeEquals(b, 1, 2, 1));
  ASSERT_FALSE(b->RangeEquals(a, 1, 2, 1));
  // NaN not in tested range
  ASSERT_TRUE(a->RangeEquals(b, 0, 1, 0));
  ASSERT_TRUE(b->RangeEquals(a, 0, 1, 0));
}

template <typename TYPE>
void CheckFloatingInfinityEquality() {
  using V = NumericArgType<TYPE>;
  std::shared_ptr<Array> a, b;
  std::shared_ptr<DataType> type = TypeTraits<TYPE>::type_singleton();

  const auto infinity = std::numeric_limits<V>::infinity();

  for (auto nans_equal : {false, true}) {
    // Infinity in a null entry
    ArrayFromVector<TYPE, V>(type, {true, false}, {V(0.5), infinity}, &a);
    ArrayFromVector<TYPE, V>(type, {true, false}, {V(0.5), -infinity}, &b);
    ASSERT_TRUE(a->Equals(b));
    ASSERT_TRUE(b->Equals(a));
    ASSERT_TRUE(a->ApproxEquals(b, EqualOptions().atol(1e-5).nans_equal(nans_equal)));
    ASSERT_TRUE(b->ApproxEquals(a, EqualOptions().atol(1e-5).nans_equal(nans_equal)));
    ASSERT_TRUE(a->RangeEquals(b, 0, 2, 0));
    ASSERT_TRUE(b->RangeEquals(a, 0, 2, 0));
    ASSERT_TRUE(a->RangeEquals(b, 1, 2, 1));
    ASSERT_TRUE(b->RangeEquals(a, 1, 2, 1));

    // Infinity in a valid entry
    ArrayFromVector<TYPE, V>(type, {false, true}, {V(0.5), infinity}, &a);
    ArrayFromVector<TYPE, V>(type, {false, true}, {V(0.5), infinity}, &b);
    ASSERT_TRUE(a->Equals(b));
    ASSERT_TRUE(b->Equals(a));
    ASSERT_TRUE(a->ApproxEquals(b, EqualOptions().atol(1e-5).nans_equal(nans_equal)));
    ASSERT_TRUE(b->ApproxEquals(a, EqualOptions().atol(1e-5).nans_equal(nans_equal)));
    ASSERT_TRUE(a->ApproxEquals(b, EqualOptions().atol(1e-5).nans_equal(nans_equal)));
    ASSERT_TRUE(b->ApproxEquals(a, EqualOptions().atol(1e-5).nans_equal(nans_equal)));
    // Infinity in tested range
    ASSERT_TRUE(a->RangeEquals(b, 0, 2, 0));
    ASSERT_TRUE(b->RangeEquals(a, 0, 2, 0));
    ASSERT_TRUE(a->RangeEquals(b, 1, 2, 1));
    ASSERT_TRUE(b->RangeEquals(a, 1, 2, 1));
    // Infinity not in tested range
    ASSERT_TRUE(a->RangeEquals(b, 0, 1, 0));
    ASSERT_TRUE(b->RangeEquals(a, 0, 1, 0));

    // Infinity != non-infinity
    ArrayFromVector<TYPE, V>(type, {false, true}, {V(0.5), -infinity}, &a);
    ArrayFromVector<TYPE, V>(type, {false, true}, {V(0.5), V(0.0)}, &b);
    ASSERT_FALSE(a->Equals(b));
    ASSERT_FALSE(b->Equals(a));
    ASSERT_FALSE(a->ApproxEquals(b, EqualOptions().atol(1e-5).nans_equal(nans_equal)));
    ASSERT_FALSE(b->ApproxEquals(a));
    ASSERT_FALSE(a->ApproxEquals(b, EqualOptions().atol(1e-5).nans_equal(nans_equal)));
    ASSERT_FALSE(b->ApproxEquals(a, EqualOptions().atol(1e-5).nans_equal(nans_equal)));
    // Infinity != Negative infinity
    ArrayFromVector<TYPE, V>(type, {true, true}, {V(0.5), -infinity}, &a);
    ArrayFromVector<TYPE, V>(type, {true, true}, {V(0.5), infinity}, &b);
    ASSERT_FALSE(a->Equals(b));
    ASSERT_FALSE(b->Equals(a));
    ASSERT_FALSE(a->ApproxEquals(b));
    ASSERT_FALSE(b->ApproxEquals(a));
    ASSERT_FALSE(a->ApproxEquals(b, EqualOptions().atol(1e-5).nans_equal(nans_equal)));
    ASSERT_FALSE(b->ApproxEquals(a, EqualOptions().atol(1e-5).nans_equal(nans_equal)));
    // Infinity in tested range
    ASSERT_FALSE(a->RangeEquals(b, 0, 2, 0));
    ASSERT_FALSE(b->RangeEquals(a, 0, 2, 0));
    ASSERT_FALSE(a->RangeEquals(b, 1, 2, 1));
    ASSERT_FALSE(b->RangeEquals(a, 1, 2, 1));
    // Infinity not in tested range
    ASSERT_TRUE(a->RangeEquals(b, 0, 1, 0));
    ASSERT_TRUE(b->RangeEquals(a, 0, 1, 0));
  }
}

template <typename TYPE>
void CheckFloatingZeroEquality() {
  using V = NumericArgType<TYPE>;
  std::shared_ptr<Array> a, b;
  std::shared_ptr<DataType> type = TypeTraits<TYPE>::type_singleton();

  ArrayFromVector<TYPE, V>(type, {true, false}, {V(0.0), V(1.0)}, &a);
  ArrayFromVector<TYPE, V>(type, {true, false}, {V(0.0), V(1.0)}, &b);
  ASSERT_TRUE(a->Equals(b));
  ASSERT_TRUE(b->Equals(a));
  for (auto nans_equal : {false, true}) {
    for (auto signed_zeros_equal : {false, true}) {
      auto opts =
          EqualOptions().nans_equal(nans_equal).signed_zeros_equal(signed_zeros_equal);
      ASSERT_TRUE(a->Equals(b, opts));
      ASSERT_TRUE(b->Equals(a, opts));
      ASSERT_TRUE(a->RangeEquals(b, 0, 2, 0, opts));
      ASSERT_TRUE(b->RangeEquals(a, 0, 2, 0, opts));
      ASSERT_TRUE(a->RangeEquals(b, 1, 2, 1, opts));
      ASSERT_TRUE(b->RangeEquals(a, 1, 2, 1, opts));
    }
  }

  ArrayFromVector<TYPE, V>(type, {true, false}, {V(0.0), V(1.0)}, &a);
  ArrayFromVector<TYPE, V>(type, {true, false}, {V(-0.0), V(1.0)}, &b);
  for (auto nans_equal : {false, true}) {
    auto opts = EqualOptions().nans_equal(nans_equal);
    ASSERT_TRUE(a->Equals(b, opts));
    ASSERT_TRUE(b->Equals(a, opts));
    ASSERT_FALSE(a->Equals(b, opts.signed_zeros_equal(false)));
    ASSERT_FALSE(b->Equals(a, opts.signed_zeros_equal(false)));
    ASSERT_TRUE(a->RangeEquals(b, 0, 2, 0));
    ASSERT_TRUE(b->RangeEquals(a, 0, 2, 0));
    ASSERT_FALSE(a->RangeEquals(b, 0, 2, 0, opts.signed_zeros_equal(false)));
    ASSERT_FALSE(b->RangeEquals(a, 0, 2, 0, opts.signed_zeros_equal(false)));
    ASSERT_TRUE(a->RangeEquals(b, 1, 2, 1));
    ASSERT_TRUE(b->RangeEquals(a, 1, 2, 1));
    ASSERT_TRUE(a->RangeEquals(b, 1, 2, 1, opts.signed_zeros_equal(false)));
    ASSERT_TRUE(b->RangeEquals(a, 1, 2, 1, opts.signed_zeros_equal(false)));
  }
}

template <typename TYPE>
void CheckFloatApproxEqualsWithUlpDistance() {
  using CType =
      std::conditional_t<is_half_float_type<TYPE>::value, Float16, typename TYPE::c_type>;
  auto type = TypeTraits<TYPE>::type_singleton();
  std::vector<CType> a, b;
  a = {CType(NAN), CType(+0.0), CType(INFINITY)};
  b = {CType(NAN), CType(-0.0), CType(INFINITY)};
  if constexpr (is_half_float_type<TYPE>::value) {
    a.push_back(Float16(1.00097656));
    b.push_back(Float16(0.999511719f));
  } else if constexpr (std::is_same_v<TYPE, DoubleType>) {
    a.push_back(CType(0.9999999999999999));
    b.push_back(CType(1.0000000000000002));
  } else if constexpr (std::is_same_v<TYPE, FloatType>) {
    a.push_back(CType(1.0000001f));
    b.push_back(CType(0.99999994f));
  }

  std::shared_ptr<Array> array_a, array_b;
  ArrayFromVector<TYPE>(type, a, &array_a);
  ArrayFromVector<TYPE>(type, b, &array_b);
  auto options = EqualOptions::Defaults().ulp_distance(2);

  // Check with NaN
  ASSERT_FALSE(array_a->Equals(array_b, options));
  ASSERT_TRUE(array_a->Equals(array_b, options.nans_equal(true)));

  // Check With Signed Zero
  ASSERT_FALSE(
      array_a->Equals(array_b, options.nans_equal(true).signed_zeros_equal(false)));

  // Check with Ulp Distance
  ASSERT_FALSE(array_a->Equals(array_b, options.nans_equal(true).ulp_distance(1)));
}

template <typename Type>
void CheckFloatEqualsWithPhysicalRepresentation() {
  using CType =
      std::conditional_t<is_half_float_type<Type>::value, Float16, typename Type::c_type>;
  using UIntType =
      std::conditional_t<sizeof(CType) == 2, uint16_t,
                         std::conditional_t<sizeof(CType) == 4, uint32_t, uint64_t>>;

  auto nan_value_1 = CType(NAN);
  auto nan_value_2 = util::SafeCopy<CType>(
      static_cast<UIntType>(util::SafeCopy<UIntType>(nan_value_1) + 1));

  std::shared_ptr<Array> arr1;
  std::shared_ptr<Array> arr2;
  std::shared_ptr<Array> arr3;

  ArrayFromVector<Type, CType>({CType(1), CType(2), CType(3), nan_value_1}, &arr1);
  ArrayFromVector<Type, CType>({CType(1), CType(2), CType(3), nan_value_2}, &arr2);
  ArrayFromVector<Type, CType>({CType(1), CType(2), CType(3), nan_value_1}, &arr3);

  auto opts = EqualOptions::Defaults();

  ASSERT_FALSE(arr1->Equals(*arr2, opts));
  ASSERT_FALSE(arr1->Equals(*arr3, opts));

  // nan_equal is false
  ASSERT_FALSE(arr1->Equals(*arr2, opts.physical_repr_equal(true)));
  ASSERT_TRUE(arr1->Equals(*arr3, opts.physical_repr_equal(true)));

  ASSERT_TRUE(arr1->Equals(*arr2, opts.physical_repr_equal(true).nans_equal(true)));
  ASSERT_TRUE(arr1->Equals(*arr3, opts.physical_repr_equal(true).nans_equal(true)));
}

TEST(TestPrimitiveAdHoc, FloatingApproxEquals) {
  CheckApproxEquals<FloatType>();
  CheckApproxEquals<DoubleType>();
}

TEST(TestPrimitiveAdHoc, FloatingApproxEqualsWithAtol) {
  CheckFloatApproxEqualsWithAtol<FloatType>();
  CheckFloatApproxEqualsWithAtol<DoubleType>();
}

TEST(TestPrimitiveAdHoc, FloatingSliceApproxEquals) {
  CheckSliceApproxEquals<FloatType>();
  CheckSliceApproxEquals<DoubleType>();
}

TEST(TestPrimitiveAdHoc, FloatingNanEquality) {
  CheckFloatingNanEquality<FloatType>();
  CheckFloatingNanEquality<DoubleType>();
  CheckFloatingNanEquality<HalfFloatType>();
}

TEST(TestPrimitiveAdHoc, FloatingInfinityEquality) {
  CheckFloatingInfinityEquality<FloatType>();
  CheckFloatingInfinityEquality<DoubleType>();
  CheckFloatingInfinityEquality<HalfFloatType>();
}

TEST(TestPrimitiveAdHoc, FloatingZeroEquality) {
  CheckFloatingZeroEquality<FloatType>();
  CheckFloatingZeroEquality<DoubleType>();
  CheckFloatingZeroEquality<HalfFloatType>();
}

TEST(TestPrimitiveAdHoc, FloatingUlpDistanceEquality) {
  CheckFloatApproxEqualsWithUlpDistance<HalfFloatType>();
  CheckFloatApproxEqualsWithUlpDistance<FloatType>();
  CheckFloatApproxEqualsWithUlpDistance<DoubleType>();
}

TEST(TestPrimitiveAdHoc, FloatingPhysicalRepresentationEquality) {
  CheckFloatEqualsWithPhysicalRepresentation<HalfFloatType>();
  CheckFloatEqualsWithPhysicalRepresentation<FloatType>();
  CheckFloatEqualsWithPhysicalRepresentation<DoubleType>();
}

// ----------------------------------------------------------------------
// AdaptiveInt tests

class TestAdaptiveIntBuilder : public TestBuilder {
 public:
  void SetUp() {
    TestBuilder::SetUp();
    builder_ = std::make_shared<AdaptiveIntBuilder>(pool_);
  }

  void EnsureValuesBufferNotNull(const ArrayData& data) {
    // The values buffer should be initialized
    ASSERT_EQ(2, data.buffers.size());
    ASSERT_NE(nullptr, data.buffers[1]);
    ASSERT_NE(nullptr, data.buffers[1]->data());
  }

  void Done() {
    FinishAndCheckPadding(builder_.get(), &result_);
    EnsureValuesBufferNotNull(*result_->data());
  }

  template <typename ExpectedType>
  void TestAppendValues() {
    using CType = typename TypeTraits<ExpectedType>::CType;
    auto type = TypeTraits<ExpectedType>::type_singleton();

    std::vector<int64_t> values(
        {0, std::numeric_limits<CType>::min(), std::numeric_limits<CType>::max()});
    std::vector<CType> expected_values(
        {0, std::numeric_limits<CType>::min(), std::numeric_limits<CType>::max()});
    ArrayFromVector<ExpectedType, CType>(expected_values, &expected_);

    SetUp();
    ASSERT_OK(builder_->AppendValues(values.data(), values.size()));
    AssertTypeEqual(*builder_->type(), *type);
    ASSERT_EQ(builder_->length(), static_cast<int64_t>(values.size()));
    Done();
    ASSERT_EQ(builder_->length(), 0);
    AssertArraysEqual(*expected_, *result_);

    // Reuse builder
    builder_->Reset();
    AssertTypeEqual(*builder_->type(), *int8());
    ASSERT_OK(builder_->AppendValues(values.data(), values.size()));
    AssertTypeEqual(*builder_->type(), *type);
    ASSERT_EQ(builder_->length(), static_cast<int64_t>(values.size()));
    Done();
    ASSERT_EQ(builder_->length(), 0);
    AssertArraysEqual(*expected_, *result_);
  }

 protected:
  std::shared_ptr<AdaptiveIntBuilder> builder_;

  std::shared_ptr<Array> expected_;
  std::shared_ptr<Array> result_;
};

TEST_F(TestAdaptiveIntBuilder, TestInt8) {
  ASSERT_EQ(builder_->type()->id(), Type::INT8);
  ASSERT_EQ(builder_->length(), 0);
  ASSERT_OK(builder_->Append(0));
  ASSERT_EQ(builder_->length(), 1);
  ASSERT_OK(builder_->Append(127));
  ASSERT_EQ(builder_->length(), 2);
  ASSERT_OK(builder_->Append(-128));
  ASSERT_EQ(builder_->length(), 3);

  Done();

  std::vector<int8_t> expected_values({0, 127, -128});
  ArrayFromVector<Int8Type, int8_t>(expected_values, &expected_);
  AssertArraysEqual(*expected_, *result_);
}

TEST_F(TestAdaptiveIntBuilder, TestInt16) {
  ASSERT_OK(builder_->Append(0));
  ASSERT_EQ(builder_->type()->id(), Type::INT8);
  ASSERT_OK(builder_->Append(128));
  ASSERT_EQ(builder_->type()->id(), Type::INT16);
  Done();

  std::vector<int16_t> expected_values({0, 128});
  ArrayFromVector<Int16Type, int16_t>(expected_values, &expected_);
  AssertArraysEqual(*expected_, *result_);

  SetUp();
  ASSERT_OK(builder_->Append(-129));
  expected_values = {-129};
  Done();

  ArrayFromVector<Int16Type, int16_t>(expected_values, &expected_);
  AssertArraysEqual(*expected_, *result_);

  SetUp();
  ASSERT_OK(builder_->Append(std::numeric_limits<int16_t>::max()));
  ASSERT_OK(builder_->Append(std::numeric_limits<int16_t>::min()));
  expected_values = {std::numeric_limits<int16_t>::max(),
                     std::numeric_limits<int16_t>::min()};
  Done();

  ArrayFromVector<Int16Type, int16_t>(expected_values, &expected_);
  AssertArraysEqual(*expected_, *result_);
}

TEST_F(TestAdaptiveIntBuilder, TestInt16Nulls) {
  ASSERT_OK(builder_->Append(0));
  ASSERT_EQ(builder_->type()->id(), Type::INT8);
  ASSERT_OK(builder_->Append(128));
  ASSERT_EQ(builder_->type()->id(), Type::INT16);
  ASSERT_OK(builder_->AppendNull());
  ASSERT_EQ(builder_->type()->id(), Type::INT16);
  ASSERT_EQ(1, builder_->null_count());
  Done();

  std::vector<int16_t> expected_values({0, 128, 0});
  ArrayFromVector<Int16Type, int16_t>({1, 1, 0}, expected_values, &expected_);
  ASSERT_ARRAYS_EQUAL(*expected_, *result_);
}

TEST_F(TestAdaptiveIntBuilder, TestInt32) {
  ASSERT_OK(builder_->Append(0));
  ASSERT_EQ(builder_->type()->id(), Type::INT8);
  ASSERT_OK(
      builder_->Append(static_cast<int64_t>(std::numeric_limits<int16_t>::max()) + 1));
  ASSERT_EQ(builder_->type()->id(), Type::INT32);
  Done();

  std::vector<int32_t> expected_values(
      {0, static_cast<int32_t>(std::numeric_limits<int16_t>::max()) + 1});
  ArrayFromVector<Int32Type, int32_t>(expected_values, &expected_);
  AssertArraysEqual(*expected_, *result_);

  SetUp();
  ASSERT_OK(
      builder_->Append(static_cast<int64_t>(std::numeric_limits<int16_t>::min()) - 1));
  expected_values = {static_cast<int32_t>(std::numeric_limits<int16_t>::min()) - 1};
  Done();

  ArrayFromVector<Int32Type, int32_t>(expected_values, &expected_);
  AssertArraysEqual(*expected_, *result_);

  SetUp();
  ASSERT_OK(builder_->Append(std::numeric_limits<int32_t>::max()));
  ASSERT_OK(builder_->Append(std::numeric_limits<int32_t>::min()));
  expected_values = {std::numeric_limits<int32_t>::max(),
                     std::numeric_limits<int32_t>::min()};
  Done();

  ArrayFromVector<Int32Type, int32_t>(expected_values, &expected_);
  AssertArraysEqual(*expected_, *result_);
}

TEST_F(TestAdaptiveIntBuilder, TestInt64) {
  ASSERT_OK(builder_->Append(0));
  ASSERT_EQ(builder_->type()->id(), Type::INT8);
  ASSERT_OK(
      builder_->Append(static_cast<int64_t>(std::numeric_limits<int32_t>::max()) + 1));
  ASSERT_EQ(builder_->type()->id(), Type::INT64);
  Done();

  std::vector<int64_t> expected_values(
      {0, static_cast<int64_t>(std::numeric_limits<int32_t>::max()) + 1});
  ArrayFromVector<Int64Type, int64_t>(expected_values, &expected_);
  AssertArraysEqual(*expected_, *result_);

  SetUp();
  ASSERT_OK(
      builder_->Append(static_cast<int64_t>(std::numeric_limits<int32_t>::min()) - 1));
  expected_values = {static_cast<int64_t>(std::numeric_limits<int32_t>::min()) - 1};
  Done();

  ArrayFromVector<Int64Type, int64_t>(expected_values, &expected_);
  AssertArraysEqual(*expected_, *result_);

  SetUp();
  ASSERT_OK(builder_->Append(std::numeric_limits<int64_t>::max()));
  ASSERT_OK(builder_->Append(std::numeric_limits<int64_t>::min()));
  expected_values = {std::numeric_limits<int64_t>::max(),
                     std::numeric_limits<int64_t>::min()};
  Done();

  ArrayFromVector<Int64Type, int64_t>(expected_values, &expected_);
  AssertArraysEqual(*expected_, *result_);
}

TEST_F(TestAdaptiveIntBuilder, TestManyAppends) {
  // More than the builder's internal scratchpad size
  const int32_t n_values = 99999;
  std::vector<int32_t> expected_values(n_values);

  for (int32_t i = 0; i < n_values; ++i) {
    int32_t val = (i & 1) ? i : -i;
    expected_values[i] = val;
    ASSERT_OK(builder_->Append(val));
    ASSERT_EQ(builder_->length(), i + 1);
  }
  ASSERT_EQ(builder_->type()->id(), Type::INT32);
  Done();

  ArrayFromVector<Int32Type, int32_t>(expected_values, &expected_);
  AssertArraysEqual(*expected_, *result_);
}

TEST_F(TestAdaptiveIntBuilder, TestAppendValues) {
  this->template TestAppendValues<Int64Type>();
  this->template TestAppendValues<Int32Type>();
  this->template TestAppendValues<Int16Type>();
  this->template TestAppendValues<Int8Type>();
}

TEST_F(TestAdaptiveIntBuilder, TestAssertZeroPadded) {
  std::vector<int64_t> values(
      {0, static_cast<int64_t>(std::numeric_limits<int32_t>::max()) + 1});
  ASSERT_OK(builder_->AppendValues(values.data(), values.size()));
  Done();
}

TEST_F(TestAdaptiveIntBuilder, TestAppendNull) {
  int64_t size = 1000;
  ASSERT_OK(builder_->Append(127));
  ASSERT_EQ(0, builder_->null_count());
  for (unsigned index = 1; index < size - 1; ++index) {
    ASSERT_OK(builder_->AppendNull());
    ASSERT_EQ(index, builder_->null_count());
  }
  ASSERT_OK(builder_->Append(-128));
  ASSERT_EQ(size - 2, builder_->null_count());

  Done();

  std::vector<bool> expected_valid(size, false);
  expected_valid[0] = true;
  expected_valid[size - 1] = true;
  std::vector<int8_t> expected_values(size);
  expected_values[0] = 127;
  expected_values[size - 1] = -128;
  std::shared_ptr<Array> expected;
  ArrayFromVector<Int8Type, int8_t>(expected_valid, expected_values, &expected_);
  AssertArraysEqual(*expected_, *result_);
}

TEST_F(TestAdaptiveIntBuilder, TestAppendNulls) {
  constexpr int64_t size = 10;
  ASSERT_EQ(0, builder_->null_count());
  ASSERT_OK(builder_->AppendNulls(0));
  ASSERT_OK(builder_->AppendNulls(size));
  ASSERT_OK(builder_->AppendNulls(0));
  ASSERT_EQ(size, builder_->null_count());

  Done();

  for (unsigned index = 0; index < size; ++index) {
    ASSERT_FALSE(result_->IsValid(index));
  }
}

TEST_F(TestAdaptiveIntBuilder, TestAppendEmptyValue) {
  ASSERT_OK(builder_->AppendEmptyValues(0));
  ASSERT_OK(builder_->AppendNulls(2));
  ASSERT_OK(builder_->AppendEmptyValue());
  ASSERT_OK(builder_->Append(42));
  ASSERT_OK(builder_->AppendEmptyValues(2));
  Done();

  ASSERT_OK(result_->ValidateFull());
  // NOTE: The fact that we get 0 is really an implementation detail
  AssertArraysEqual(*result_, *ArrayFromJSON(int8(), "[null, null, 0, 42, 0, 0]"));
}

TEST_F(TestAdaptiveIntBuilder, Empty) { Done(); }

TEST(TestAdaptiveIntBuilderWithStartIntSize, TestReset) {
  auto builder = std::make_shared<AdaptiveIntBuilder>(
      static_cast<uint8_t>(sizeof(int16_t)), default_memory_pool());
  AssertTypeEqual(*int16(), *builder->type());

  ASSERT_OK(
      builder->Append(static_cast<int64_t>(std::numeric_limits<int16_t>::max()) + 1));
  AssertTypeEqual(*int32(), *builder->type());

  builder->Reset();
  AssertTypeEqual(*int16(), *builder->type());
}

class TestAdaptiveUIntBuilder : public TestBuilder {
 public:
  void SetUp() {
    TestBuilder::SetUp();
    builder_ = std::make_shared<AdaptiveUIntBuilder>(pool_);
  }

  void Done() { FinishAndCheckPadding(builder_.get(), &result_); }

  template <typename ExpectedType>
  void TestAppendValues() {
    using CType = typename TypeTraits<ExpectedType>::CType;
    auto type = TypeTraits<ExpectedType>::type_singleton();

    std::vector<uint64_t> values(
        {0, std::numeric_limits<CType>::min(), std::numeric_limits<CType>::max()});
    std::vector<CType> expected_values(
        {0, std::numeric_limits<CType>::min(), std::numeric_limits<CType>::max()});
    ArrayFromVector<ExpectedType, CType>(expected_values, &expected_);

    SetUp();
    ASSERT_OK(builder_->AppendValues(values.data(), values.size()));
    AssertTypeEqual(*builder_->type(), *type);
    ASSERT_EQ(builder_->length(), static_cast<int64_t>(values.size()));
    Done();
    ASSERT_EQ(builder_->length(), 0);
    AssertArraysEqual(*expected_, *result_);

    // Reuse builder
    builder_->Reset();
    AssertTypeEqual(*builder_->type(), *uint8());
    ASSERT_OK(builder_->AppendValues(values.data(), values.size()));
    AssertTypeEqual(*builder_->type(), *type);
    ASSERT_EQ(builder_->length(), static_cast<int64_t>(values.size()));
    Done();
    ASSERT_EQ(builder_->length(), 0);
    AssertArraysEqual(*expected_, *result_);
  }

 protected:
  std::shared_ptr<AdaptiveUIntBuilder> builder_;

  std::shared_ptr<Array> expected_;
  std::shared_ptr<Array> result_;
};

TEST_F(TestAdaptiveUIntBuilder, TestUInt8) {
  ASSERT_EQ(builder_->length(), 0);
  ASSERT_OK(builder_->Append(0));
  ASSERT_EQ(builder_->length(), 1);
  ASSERT_OK(builder_->Append(255));
  ASSERT_EQ(builder_->length(), 2);

  Done();

  std::vector<uint8_t> expected_values({0, 255});
  ArrayFromVector<UInt8Type, uint8_t>(expected_values, &expected_);
  ASSERT_TRUE(expected_->Equals(result_));
}

TEST_F(TestAdaptiveUIntBuilder, TestUInt16) {
  ASSERT_OK(builder_->Append(0));
  ASSERT_EQ(builder_->type()->id(), Type::UINT8);
  ASSERT_OK(builder_->Append(256));
  ASSERT_EQ(builder_->type()->id(), Type::UINT16);
  Done();

  std::vector<uint16_t> expected_values({0, 256});
  ArrayFromVector<UInt16Type, uint16_t>(expected_values, &expected_);
  ASSERT_ARRAYS_EQUAL(*expected_, *result_);

  SetUp();
  ASSERT_OK(builder_->Append(std::numeric_limits<uint16_t>::max()));
  expected_values = {std::numeric_limits<uint16_t>::max()};
  Done();

  ArrayFromVector<UInt16Type, uint16_t>(expected_values, &expected_);
  ASSERT_TRUE(expected_->Equals(result_));
}

TEST_F(TestAdaptiveUIntBuilder, TestUInt16Nulls) {
  ASSERT_OK(builder_->Append(0));
  ASSERT_EQ(builder_->type()->id(), Type::UINT8);
  ASSERT_OK(builder_->Append(256));
  ASSERT_EQ(builder_->type()->id(), Type::UINT16);
  ASSERT_OK(builder_->AppendNull());
  ASSERT_EQ(builder_->type()->id(), Type::UINT16);
  ASSERT_EQ(1, builder_->null_count());
  Done();

  std::vector<uint16_t> expected_values({0, 256, 0});
  ArrayFromVector<UInt16Type, uint16_t>({1, 1, 0}, expected_values, &expected_);
  ASSERT_ARRAYS_EQUAL(*expected_, *result_);
}

TEST_F(TestAdaptiveUIntBuilder, TestUInt32) {
  ASSERT_OK(builder_->Append(0));
  ASSERT_EQ(builder_->type()->id(), Type::UINT8);
  ASSERT_OK(
      builder_->Append(static_cast<uint64_t>(std::numeric_limits<uint16_t>::max()) + 1));
  ASSERT_EQ(builder_->type()->id(), Type::UINT32);
  Done();

  std::vector<uint32_t> expected_values(
      {0, static_cast<uint32_t>(std::numeric_limits<uint16_t>::max()) + 1});
  ArrayFromVector<UInt32Type, uint32_t>(expected_values, &expected_);
  ASSERT_TRUE(expected_->Equals(result_));

  SetUp();
  ASSERT_OK(builder_->Append(std::numeric_limits<uint32_t>::max()));
  expected_values = {std::numeric_limits<uint32_t>::max()};
  Done();

  ArrayFromVector<UInt32Type, uint32_t>(expected_values, &expected_);
  ASSERT_TRUE(expected_->Equals(result_));
}

TEST_F(TestAdaptiveUIntBuilder, TestUInt64) {
  ASSERT_OK(builder_->Append(0));
  ASSERT_EQ(builder_->type()->id(), Type::UINT8);
  ASSERT_OK(
      builder_->Append(static_cast<uint64_t>(std::numeric_limits<uint32_t>::max()) + 1));
  ASSERT_EQ(builder_->type()->id(), Type::UINT64);
  Done();

  std::vector<uint64_t> expected_values(
      {0, static_cast<uint64_t>(std::numeric_limits<uint32_t>::max()) + 1});
  ArrayFromVector<UInt64Type, uint64_t>(expected_values, &expected_);
  ASSERT_TRUE(expected_->Equals(result_));

  SetUp();
  ASSERT_OK(builder_->Append(std::numeric_limits<uint64_t>::max()));
  expected_values = {std::numeric_limits<uint64_t>::max()};
  Done();

  ArrayFromVector<UInt64Type, uint64_t>(expected_values, &expected_);
  ASSERT_TRUE(expected_->Equals(result_));
}

TEST_F(TestAdaptiveUIntBuilder, TestManyAppends) {
  // More than the builder's internal scratchpad size
  const int32_t n_values = 99999;
  std::vector<uint32_t> expected_values(n_values);

  for (int32_t i = 0; i < n_values; ++i) {
    auto val = static_cast<uint32_t>(i);
    expected_values[i] = val;
    ASSERT_OK(builder_->Append(val));
    ASSERT_EQ(builder_->length(), i + 1);
  }
  ASSERT_EQ(builder_->type()->id(), Type::UINT32);
  Done();

  ArrayFromVector<UInt32Type, uint32_t>(expected_values, &expected_);
  AssertArraysEqual(*expected_, *result_);
}

TEST_F(TestAdaptiveUIntBuilder, TestAppendValues) {
  this->template TestAppendValues<UInt64Type>();
  this->template TestAppendValues<UInt32Type>();
  this->template TestAppendValues<UInt16Type>();
  this->template TestAppendValues<UInt8Type>();
}

TEST_F(TestAdaptiveUIntBuilder, TestAssertZeroPadded) {
  std::vector<uint64_t> values(
      {0, static_cast<uint64_t>(std::numeric_limits<uint32_t>::max()) + 1});
  ASSERT_OK(builder_->AppendValues(values.data(), values.size()));
  Done();
}

TEST_F(TestAdaptiveUIntBuilder, TestAppendNull) {
  int64_t size = 1000;
  ASSERT_OK(builder_->Append(254));
  for (unsigned index = 1; index < size - 1; ++index) {
    ASSERT_OK(builder_->AppendNull());
    ASSERT_EQ(index, builder_->null_count());
  }
  ASSERT_OK(builder_->Append(255));

  Done();

  std::vector<bool> expected_valid(size, false);
  expected_valid[0] = true;
  expected_valid[size - 1] = true;
  std::vector<uint8_t> expected_values(size);
  expected_values[0] = 254;
  expected_values[size - 1] = 255;
  std::shared_ptr<Array> expected;
  ArrayFromVector<UInt8Type, uint8_t>(expected_valid, expected_values, &expected_);
  AssertArraysEqual(*expected_, *result_);
}

TEST_F(TestAdaptiveUIntBuilder, TestAppendNulls) {
  constexpr int64_t size = 10;
  ASSERT_OK(builder_->AppendNulls(0));
  ASSERT_OK(builder_->AppendNulls(size));
  ASSERT_OK(builder_->AppendNulls(0));
  ASSERT_EQ(size, builder_->null_count());

  Done();

  for (unsigned index = 0; index < size; ++index) {
    ASSERT_FALSE(result_->IsValid(index));
  }
}

TEST_F(TestAdaptiveUIntBuilder, TestAppendEmptyValue) {
  ASSERT_OK(builder_->AppendEmptyValues(0));
  ASSERT_OK(builder_->AppendNulls(2));
  ASSERT_OK(builder_->AppendEmptyValue());
  ASSERT_OK(builder_->Append(42));
  ASSERT_OK(builder_->AppendEmptyValues(2));
  Done();

  ASSERT_OK(result_->ValidateFull());
  // NOTE: The fact that we get 0 is really an implementation detail
  AssertArraysEqual(*result_, *ArrayFromJSON(uint8(), "[null, null, 0, 42, 0, 0]"));
}

TEST_F(TestAdaptiveUIntBuilder, TestAppendValuesAfterAppend) {
  ASSERT_OK(builder_->Append(1));
  ASSERT_OK(builder_->Append(2));
  ASSERT_OK(builder_->Append(3));
  ASSERT_OK(builder_->Append(4));
  std::vector<uint64_t> values{5, 6, 7, 8};
  ASSERT_OK(builder_->AppendValues(values.data(), values.size()));
  Done();
  ASSERT_OK(result_->ValidateFull());

  std::shared_ptr<Array> expected;
  ArrayFromVector<UInt8Type>({1, 2, 3, 4, 5, 6, 7, 8}, &expected);
  AssertArraysEqual(*expected, *result_);
}

TEST(TestAdaptiveUIntBuilderWithStartIntSize, TestReset) {
  auto builder = std::make_shared<AdaptiveUIntBuilder>(
      static_cast<uint8_t>(sizeof(uint16_t)), default_memory_pool());
  AssertTypeEqual(uint16(), builder->type());

  ASSERT_OK(
      builder->Append(static_cast<uint64_t>(std::numeric_limits<uint16_t>::max()) + 1));
  AssertTypeEqual(uint32(), builder->type());

  builder->Reset();
  AssertTypeEqual(uint16(), builder->type());
}

template <typename PType>
class TestPrimitiveArray : public ::testing::Test {
 public:
  using ElementType = typename PType::T;

  void SetUp() {
    pool_ = default_memory_pool();
    GenerateInput();
  }

  void GenerateInput() {
    validity_ = std::vector<bool>{true, false, true, true, false, true};
    values_ = std::vector<ElementType>{0, 1, 1, 0, 1, 1};
  }

 protected:
  MemoryPool* pool_;
  std::vector<bool> validity_;
  std::vector<ElementType> values_;
};

template <>
void TestPrimitiveArray<PDayTimeInterval>::GenerateInput() {
  validity_ = std::vector<bool>{true, false};
  values_ = std::vector<DayTimeIntervalType::DayMilliseconds>{{0, 10}, {1, 0}};
}

template <>
void TestPrimitiveArray<PMonthDayNanoInterval>::GenerateInput() {
  validity_ = std::vector<bool>{false, true};
  values_ =
      std::vector<MonthDayNanoIntervalType::MonthDayNanos>{{0, 10, 100}, {1, 0, 10}};
}

TYPED_TEST_SUITE(TestPrimitiveArray, Primitives);

TYPED_TEST(TestPrimitiveArray, IndexOperator) {
  typename TypeParam::BuilderType builder;
  ASSERT_OK(builder.Reserve(this->values_.size()));
  ASSERT_OK(builder.AppendValues(this->values_, this->validity_));
  ASSERT_OK_AND_ASSIGN(auto array, builder.Finish());

  const auto& carray = checked_cast<typename TypeParam::ArrayType&>(*array);

  ASSERT_EQ(this->values_.size(), carray.length());
  for (int64_t i = 0; i < carray.length(); ++i) {
    auto res = carray[i];
    if (this->validity_[i]) {
      ASSERT_TRUE(res.has_value());
      ASSERT_EQ(this->values_[i], res.value());
    } else {
      ASSERT_FALSE(res.has_value());
      ASSERT_EQ(res, std::nullopt);
    }
  }
}

class TestHalfFloatBuilder : public ::testing::Test {
 public:
  void VerifyValue(const HalfFloatBuilder& builder, int64_t index, float expected) {
    ASSERT_EQ(builder.GetValue(index), Float16(expected).bits());
    ASSERT_EQ(builder.GetValue<Float16>(index), Float16(expected));
    ASSERT_EQ(builder.GetValue<uint16_t>(index), Float16(expected).bits());
    ASSERT_EQ(builder[index], Float16(expected).bits());
  }
};

TEST_F(TestHalfFloatBuilder, TestAppend) {
  HalfFloatBuilder builder;
  ASSERT_OK(builder.Append(Float16(0.0f)));
  ASSERT_OK(builder.Append(Float16(1.0f).bits()));
  ASSERT_OK(builder.AppendNull());
  ASSERT_OK(builder.Reserve(3));
  builder.UnsafeAppend(Float16(3.0f));
  builder.UnsafeAppend(Float16(4.0f).bits());
  builder.UnsafeAppend(uint16_t{15872});  // 1.5f

  VerifyValue(builder, 0, 0.0f);
  VerifyValue(builder, 1, 1.0f);
  VerifyValue(builder, 3, 3.0f);
  VerifyValue(builder, 4, 4.0f);
  VerifyValue(builder, 5, 1.5f);
}

TEST_F(TestHalfFloatBuilder, TestBulkAppend) {
  HalfFloatBuilder builder;

  ASSERT_OK(builder.AppendValues(5, Float16(1.5)));
  uint16_t val = Float16(2.0f).bits();
  ASSERT_OK(builder.AppendValues({val, val, val, val}, {0, 1, 0, 1}));
  ASSERT_EQ(builder.length(), 9);
  for (int i = 0; i < 5; i++) {
    VerifyValue(builder, i, 1.5f);
  }

  {
    ASSERT_OK_AND_ASSIGN(auto array, builder.Finish());
    ASSERT_OK(array->ValidateFull());
    ASSERT_EQ(array->null_count(), 2);
    ASSERT_EQ(array->length(), 9);
    auto comp = ArrayFromJSON(float16(), "[1.5,1.5,1.5,1.5,1.5,null,2,null,2]");
    AssertArraysEqual(*array, *comp);
  }

  std::vector<Float16> vals = {Float16(1.0f), Float16(2.0f), Float16(3.0f)};
  std::vector<bool> is_valid = {true, false, true};
  std::vector<uint8_t> valid_bytes = {1, 0, 1};
  std::vector<uint8_t> bitmap = {0b00000101};
  ASSERT_OK(builder.AppendValues(vals));
  ASSERT_OK(builder.AppendValues(vals, is_valid));
  ASSERT_OK(builder.AppendValues(vals.data(), vals.size(), is_valid));
  ASSERT_OK(builder.AppendValues(vals.data(), vals.size()));
  ASSERT_OK(builder.AppendValues(vals.data(), vals.size(), valid_bytes.data()));
  ASSERT_OK(builder.AppendValues(vals.data(), vals.size(), bitmap.data(), 0));

  {
    ASSERT_OK_AND_ASSIGN(auto array, builder.Finish());
    ASSERT_OK(array->ValidateFull());
    ASSERT_EQ(array->null_count(), 4);
    ASSERT_EQ(array->length(), 18);
    auto comp =
        ArrayFromJSON(float16(), "[1,2,3,1,null,3,1,null,3,1,2,3,1,null,3,1,null,3]");
    AssertArraysEqual(*array, *comp);
  }
}

class TestDayTimeIntervalBuilder : public ::testing::Test {
 public:
  void VerifyValue(const DayTimeIntervalBuilder& builder, int64_t index,
                   DayTimeIntervalType::DayMilliseconds expected) {
    ASSERT_EQ(builder.GetValue(index), expected);
    ASSERT_EQ(builder[index], expected);
  }
};

TEST_F(TestDayTimeIntervalBuilder, TestAppend) {
  DayTimeIntervalBuilder builder;
  DayTimeIntervalType::DayMilliseconds value1{1, 100};
  DayTimeIntervalType::DayMilliseconds value2{3, 200};
  DayTimeIntervalType::DayMilliseconds value3{5, 300};

  ASSERT_OK(builder.Append(value1));
  ASSERT_OK(builder.Append(value2));
  ASSERT_OK(builder.AppendNull());
  ASSERT_EQ(1, builder.null_count());  // Verify null count in builder
  ASSERT_OK(builder.Reserve(3));
  builder.UnsafeAppend(value3);

  VerifyValue(builder, 0, value1);
  VerifyValue(builder, 1, value2);
  VerifyValue(builder, 3, value3);

  ASSERT_OK_AND_ASSIGN(auto array, builder.Finish());
  const auto& day_time_array = checked_cast<const DayTimeIntervalArray&>(*array);

  // Verify null value
  ASSERT_TRUE(day_time_array.IsNull(2));
  ASSERT_EQ(1, day_time_array.null_count());

  // Verify non-null values in the array
  ASSERT_FALSE(day_time_array.IsNull(0));
  ASSERT_EQ(day_time_array.GetValue(0), value1);
  ASSERT_FALSE(day_time_array.IsNull(1));
  ASSERT_EQ(day_time_array.GetValue(1), value2);
  ASSERT_FALSE(day_time_array.IsNull(3));
  ASSERT_EQ(day_time_array.GetValue(3), value3);
}

TEST_F(TestDayTimeIntervalBuilder, TestBulkAppend) {
  DayTimeIntervalBuilder builder;
  std::vector<DayTimeIntervalType::DayMilliseconds> values{{1, 100}, {3, 200}, {5, 300}};
  std::vector<bool> is_valid{true, false, true};
  std::vector<uint8_t> is_valid_bytes{1, 0, 1};

  ASSERT_OK(builder.AppendValues(values));
  ASSERT_OK(builder.AppendValues(values, is_valid));
  ASSERT_OK(builder.AppendValues(values.data(), values.size(), is_valid_bytes.data()));

  ASSERT_OK_AND_ASSIGN(auto array, builder.Finish());
  ASSERT_OK(array->ValidateFull());
  ASSERT_EQ(array->null_count(), 2);
  ASSERT_EQ(array->length(), 9);

  const auto& day_time_array = checked_cast<const DayTimeIntervalArray&>(*array);
  ASSERT_EQ(day_time_array.GetValue(0), values[0]);
  ASSERT_TRUE(day_time_array.IsNull(4));
  ASSERT_TRUE(day_time_array.IsNull(7));
  ASSERT_EQ(day_time_array.GetValue(2), values[2]);
}

TEST_F(TestDayTimeIntervalBuilder, TestConstructors) {
  DayTimeIntervalBuilder builder1;
  ASSERT_EQ(builder1.type()->id(), Type::INTERVAL_DAY_TIME);

  auto pool = default_memory_pool();
  DayTimeIntervalBuilder builder2(pool);
  ASSERT_EQ(builder2.type()->id(), Type::INTERVAL_DAY_TIME);

  auto type = day_time_interval();
  DayTimeIntervalBuilder builder3(type, pool);
  ASSERT_EQ(builder3.type()->id(), Type::INTERVAL_DAY_TIME);
  ASSERT_TRUE(builder3.type()->Equals(type));
}

}  // namespace arrow
