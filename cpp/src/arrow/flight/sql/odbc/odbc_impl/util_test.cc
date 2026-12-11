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

#include "arrow/flight/sql/odbc/odbc_impl/util.h"

#include "arrow/flight/sql/odbc/odbc_impl/calendar_utils.h"

#include "arrow/compute/initialize.h"
#include "arrow/testing/builder.h"
#include "arrow/testing/gtest_util.h"
#include "arrow/testing/util.h"
#include "arrow/util/checked_cast.h"
#include "arrow/util/time.h"
#include "gtest/gtest.h"

namespace arrow::flight::sql::odbc {

using util::ConvertSqlPatternToRegexString;
using util::ConvertToDBMSVer;

// A global test "environment", to ensure Arrow compute kernel functions are registered

class ComputeKernelEnvironment : public ::testing::Environment {
 public:
  void SetUp() override { ASSERT_OK(arrow::compute::Initialize()); }
};

::testing::Environment* kernel_env =
    ::testing::AddGlobalTestEnvironment(new ComputeKernelEnvironment);

void AssertConvertedArray(const std::shared_ptr<Array>& expected_array,
                          const std::shared_ptr<Array>& converted_array, uint64_t size,
                          Type::type arrow_type) {
  ASSERT_EQ(converted_array->type_id(), arrow_type);
  ASSERT_EQ(converted_array->length(), size);
  ASSERT_EQ(expected_array->ToString(), converted_array->ToString());
}

std::shared_ptr<Array> convertArray(const std::shared_ptr<Array>& original_array,
                                    CDataType c_type) {
  auto converter = util::GetConverter(original_array->type_id(), c_type);
  return converter(original_array);
}

void TestArrayConversion(const std::vector<std::string>& input,
                         const std::shared_ptr<Array>& expected_array, CDataType c_type,
                         Type::type arrow_type) {
  std::shared_ptr<Array> original_array;
  ArrayFromVector<StringType, std::string>(input, &original_array);

  auto converted_array = convertArray(original_array, c_type);

  AssertConvertedArray(expected_array, converted_array, input.size(), arrow_type);
}

// The converted timestamp must keep the unit of the time array: today's date plus
// the time of day, with the input values otherwise untouched. If is_valid is not
// empty, it marks the null slots of the input, which must stay null.
template <typename TimeArrowType>
void TestTimeToTimestampConversion(
    const std::shared_ptr<DataType>& time_type,
    const std::vector<typename TimeArrowType::c_type>& input,
    const std::vector<bool>& is_valid = {}) {
  const auto unit = arrow::internal::checked_cast<const TimeType&>(*time_type).unit();

  std::shared_ptr<Array> original_array;
  if (is_valid.empty()) {
    ArrayFromVector<TimeArrowType, typename TimeArrowType::c_type>(time_type, input,
                                                                   &original_array);
  } else {
    ArrayFromVector<TimeArrowType, typename TimeArrowType::c_type>(
        time_type, is_valid, input, &original_array);
  }

  const auto seconds_from_epoch = GetTodayTimeFromEpoch();
  const int64_t units_per_second =
      arrow::util::GetTimestampConversion(TimeUnit::SECOND, unit).second;
  std::vector<int64_t> expected_data;
  expected_data.reserve(input.size());
  for (const auto& item : input) {
    expected_data.emplace_back(item + seconds_from_epoch * units_per_second);
  }

  std::shared_ptr<Array> expected;
  if (is_valid.empty()) {
    ArrayFromVector<TimestampType, int64_t>(timestamp(unit), expected_data, &expected);
  } else {
    ArrayFromVector<TimestampType, int64_t>(timestamp(unit), is_valid, expected_data,
                                            &expected);
  }

  auto converted_array = convertArray(original_array, CDataType_TIMESTAMP);

  ASSERT_TRUE(converted_array->type()->Equals(*timestamp(unit)))
      << converted_array->type()->ToString();
  ASSERT_EQ(expected->null_count(), converted_array->null_count());
  AssertConvertedArray(expected, converted_array, input.size(), Type::TIMESTAMP);
}

// 12:34:56 and 23:59:59, with as many fractional digits as the unit allows.
TEST(Utils, Time32SecondsToTimeStampArray) {
  TestTimeToTimestampConversion<Time32Type>(time32(TimeUnit::SECOND), {45296, 86399});
}

TEST(Utils, Time32MillisToTimeStampArray) {
  TestTimeToTimestampConversion<Time32Type>(time32(TimeUnit::MILLI),
                                            {45296123, 86399999});
}

TEST(Utils, Time64MicrosToTimeStampArray) {
  TestTimeToTimestampConversion<Time64Type>(time64(TimeUnit::MICRO),
                                            {45296123456, 86399999999});
}

TEST(Utils, Time64NanosToTimeStampArray) {
  TestTimeToTimestampConversion<Time64Type>(time64(TimeUnit::NANO),
                                            {45296123456789, 86399999999999});
}

TEST(Utils, TimeWithNullsToTimeStampArray) {
  TestTimeToTimestampConversion<Time32Type>(time32(TimeUnit::MILLI),
                                            {45296123, 0, 86399999}, {true, false, true});
  TestTimeToTimestampConversion<Time64Type>(
      time64(TimeUnit::NANO), {45296123456789, 0, 86399999999999}, {true, false, true});
}

// Midnight is the start of today, i.e. a time of day of zero.
TEST(Utils, MidnightTimeToTimeStampArray) {
  TestTimeToTimestampConversion<Time32Type>(time32(TimeUnit::SECOND), {0});
  TestTimeToTimestampConversion<Time32Type>(time32(TimeUnit::MILLI), {0});
  TestTimeToTimestampConversion<Time64Type>(time64(TimeUnit::MICRO), {0});
  TestTimeToTimestampConversion<Time64Type>(time64(TimeUnit::NANO), {0});
}

TEST(Utils, EmptyTimeToTimeStampArray) {
  TestTimeToTimestampConversion<Time32Type>(time32(TimeUnit::MILLI), {});
  TestTimeToTimestampConversion<Time64Type>(time64(TimeUnit::NANO), {});
}

TEST(Utils, StringToDateArray) {
  std::shared_ptr<Array> expected;
  ArrayFromVector<Date64Type, int64_t>({1579489200000, 1646881200000}, &expected);

  TestArrayConversion({"2020-01-20", "2022-03-10"}, expected, CDataType_DATE,
                      Type::DATE64);
}

TEST(Utils, StringToTimeArray) {
  std::shared_ptr<Array> expected;
  ArrayFromVector<Time64Type, int64_t>(time64(TimeUnit::MICRO),
                                       {36000000000, 43200000000}, &expected);

  TestArrayConversion({"10:00", "12:00"}, expected, CDataType_TIME, Type::TIME64);
}

TEST(Utils, ConvertSqlPatternToRegexString) {
  ASSERT_EQ(std::string("XY"), ConvertSqlPatternToRegexString("XY"));
  ASSERT_EQ(std::string("X.Y"), ConvertSqlPatternToRegexString("X_Y"));
  ASSERT_EQ(std::string("X.*Y"), ConvertSqlPatternToRegexString("X%Y"));
  ASSERT_EQ(std::string("X%Y"), ConvertSqlPatternToRegexString("X\\%Y"));
  ASSERT_EQ(std::string("X_Y"), ConvertSqlPatternToRegexString("X\\_Y"));
}

TEST(Utils, ConvertToDBMSVer) {
  ASSERT_EQ(std::string("01.02.0003"), ConvertToDBMSVer("1.2.3"));
  ASSERT_EQ(std::string("01.02.0003.0"), ConvertToDBMSVer("1.2.3.0"));
  ASSERT_EQ(std::string("01.02.0000"), ConvertToDBMSVer("1.2"));
  ASSERT_EQ(std::string("01.00.0000"), ConvertToDBMSVer("1"));
  ASSERT_EQ(std::string("01.02.0000-foo"), ConvertToDBMSVer("1.2-foo"));
  ASSERT_EQ(std::string("01.00.0000-foo"), ConvertToDBMSVer("1-foo"));
  ASSERT_EQ(std::string("10.11.0001-foo"), ConvertToDBMSVer("10.11.1-foo"));
}

}  // namespace arrow::flight::sql::odbc
