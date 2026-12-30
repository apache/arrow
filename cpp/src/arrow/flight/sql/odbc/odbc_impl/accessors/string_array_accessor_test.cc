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

#include "arrow/flight/sql/odbc/odbc_impl/accessors/string_array_accessor.h"

#include <string>

#if defined(__APPLE__)
#  include <CoreFoundation/CoreFoundation.h>
#endif
#include "arrow/flight/sql/odbc/odbc_impl/encoding.h"
#include "arrow/testing/builder.h"
#include "gtest/gtest.h"

namespace arrow::flight::sql::odbc {

TEST(StringArrayAccessor, Test_CDataType_CHAR_Basic) {
  std::vector<std::string> values = {"foo", "barx", "baz123"};
  std::shared_ptr<Array> array;
  ArrayFromVector<StringType, std::string>(values, &array);

  StringArrayFlightSqlAccessor<CDataType_CHAR, char> accessor(array.get());

  size_t max_str_len = 64;
  std::vector<char> buffer(values.size() * max_str_len);
  std::vector<ssize_t> str_len_buffer(values.size());

  ColumnBinding binding(CDataType_CHAR, 0, 0, buffer.data(), max_str_len,
                        str_len_buffer.data());

  int64_t value_offset = 0;
  Diagnostics diagnostics("Foo", "Foo", OdbcVersion::V_3);
  ASSERT_EQ(values.size(),
            accessor.GetColumnarData(&binding, 0, values.size(), value_offset, false,
                                     diagnostics, nullptr));

  for (size_t i = 0; i < values.size(); ++i) {
    ASSERT_EQ(values[i].length(), str_len_buffer[i]);
    ASSERT_EQ(values[i], std::string(buffer.data() + i * max_str_len));
  }
}

#if defined(__APPLE__)
TEST(StringArrayAccessor, Test_CDataType_CHAR_NonAsciiSystemEncoding) {
  if (CFStringGetSystemEncoding() != kCFStringEncodingMacRoman) {
    // Skip on Macs whose system encoding is not Mac Roman. For example MacCyrillic or
    // MacChineseSimp
    GTEST_SKIP() << "Expected bytes below assume the Mac Roman system encoding";
  }

  std::vector<std::string> values = {"äöüß", "😀", "café 😀", "€"};
  std::shared_ptr<Array> array;
  ArrayFromVector<StringType, std::string>(values, &array);

  StringArrayFlightSqlAccessor<CDataType_CHAR, char> accessor(array.get());
  MetadataSettings metadata_settings{};
  metadata_settings.use_macos_encoding = true;
  accessor.SetMetadataSettings(&metadata_settings);

  size_t max_str_len = 64;
  std::vector<char> buffer(values.size() * max_str_len);
  std::vector<ssize_t> str_len_buffer(values.size());

  ColumnBinding binding(CDataType_CHAR, 0, 0, buffer.data(), max_str_len,
                        str_len_buffer.data());

  int64_t value_offset = 0;
  Diagnostics diagnostics("Foo", "Foo", OdbcVersion::V_3);
  ASSERT_EQ(values.size(),
            accessor.GetColumnarData(&binding, 0, values.size(), value_offset, false,
                                     diagnostics, nullptr));

  // Checks "äöüß"
  ASSERT_EQ(4, str_len_buffer[0]);
  EXPECT_EQ("\x8A\x9A\x9F\xA7", std::string(buffer.data(), 4));

  // CoreFoundation substitutes '?' for each unrepresentable UTF-16 code unit.
  // An emoji ("😀") is a surrogate pair (2 code units), so it is converted to "??".
  ASSERT_EQ(2, str_len_buffer[1]);
  EXPECT_EQ("??", std::string(buffer.data() + max_str_len, 2));

  // Checks "café 😀", which has representable and unrepresentable characters in one
  // string
  ASSERT_EQ(7, str_len_buffer[2]);
  EXPECT_EQ("caf\x8E ??", std::string(buffer.data() + 2 * max_str_len, 7));

  // Checks "€", which is 3 bytes in UTF-8 and 1 byte in Mac Roman
  ASSERT_EQ(1, str_len_buffer[3]);
  EXPECT_EQ("\xDB", std::string(buffer.data() + 3 * max_str_len, 1));
}

TEST(StringArrayAccessor, Test_CDataType_CHAR_Utf8ByDefaultOnMacOS) {
  // Default (`UseMacOSEncoding` set to false): SQL_C_CHAR text is returned as raw UTF-8.
  std::vector<std::string> values = {"äöüß", "😀", "café 😀", "€"};
  std::shared_ptr<Array> array;
  ArrayFromVector<StringType, std::string>(values, &array);

  StringArrayFlightSqlAccessor<CDataType_CHAR, char> accessor(array.get());

  size_t max_str_len = 64;
  std::vector<char> buffer(values.size() * max_str_len);
  std::vector<ssize_t> str_len_buffer(values.size());

  ColumnBinding binding(CDataType_CHAR, 0, 0, buffer.data(), max_str_len,
                        str_len_buffer.data());

  int64_t value_offset = 0;
  Diagnostics diagnostics("Foo", "Foo", OdbcVersion::V_3);
  ASSERT_EQ(values.size(),
            accessor.GetColumnarData(&binding, 0, values.size(), value_offset, false,
                                     diagnostics, nullptr));

  // Checks "äöüß"
  ASSERT_EQ(8, str_len_buffer[0]);
  EXPECT_EQ("\xC3\xA4\xC3\xB6\xC3\xBC\xC3\x9F", std::string(buffer.data(), 8));

  // Checks "😀"
  ASSERT_EQ(4, str_len_buffer[1]);
  EXPECT_EQ("\xF0\x9F\x98\x80", std::string(buffer.data() + max_str_len, 4));

  // Checks "café 😀"
  ASSERT_EQ(10, str_len_buffer[2]);
  EXPECT_EQ("caf\xC3\xA9 \xF0\x9F\x98\x80",
            std::string(buffer.data() + 2 * max_str_len, 10));

  // Checks "€"
  ASSERT_EQ(3, str_len_buffer[3]);
  EXPECT_EQ("\xE2\x82\xAC", std::string(buffer.data() + 3 * max_str_len, 3));
}
#endif

#if defined(_WIN32)
TEST(StringArrayAccessor, Test_CDataType_CHAR_NonAsciiSystemCodePage) {
  constexpr UINT kWindowsLatin1CodePage = 1252;
  if (GetACP() != kWindowsLatin1CodePage) {
    GTEST_SKIP() << "Expected bytes below assume the Windows-1252 code page";
  }

  std::vector<std::string> values = {"äöüß", "😀", "café 😀", "€"};
  std::shared_ptr<Array> array;
  ArrayFromVector<StringType, std::string>(values, &array);

  StringArrayFlightSqlAccessor<CDataType_CHAR, char> accessor(array.get());

  size_t max_str_len = 64;
  std::vector<char> buffer(values.size() * max_str_len);
  std::vector<ssize_t> str_len_buffer(values.size());

  ColumnBinding binding(CDataType_CHAR, 0, 0, buffer.data(), max_str_len,
                        str_len_buffer.data());

  int64_t value_offset = 0;
  Diagnostics diagnostics("Foo", "Foo", OdbcVersion::V_3);
  ASSERT_EQ(values.size(),
            accessor.GetColumnarData(&binding, 0, values.size(), value_offset, false,
                                     diagnostics, nullptr));

  // Checks "äöüß"
  ASSERT_EQ(4, str_len_buffer[0]);
  EXPECT_EQ("\xE4\xF6\xFC\xDF", std::string(buffer.data(), 4));

  // Windows drops unrepresentable characters,
  // so the emoji ("😀") is converted to an empty string.
  EXPECT_EQ(0, str_len_buffer[1]);

  // Checks "café 😀", which has representable and unrepresentable characters in one
  // string
  ASSERT_EQ(5, str_len_buffer[2]);
  EXPECT_EQ("caf\xE9 ", std::string(buffer.data() + 2 * max_str_len, 5));

  // Checks "€", which is 3 bytes in UTF-8 and 1 byte in Windows-1252
  ASSERT_EQ(1, str_len_buffer[3]);
  EXPECT_EQ("\x80", std::string(buffer.data() + 3 * max_str_len, 1));
}
#endif

TEST(StringArrayAccessor, Test_CDataType_CHAR_Truncation) {
  std::vector<std::string> values = {"ABCDEFABCDEFABCDEFABCDEFABCDEFABCDEFABCDEF"};
  std::shared_ptr<Array> array;
  ArrayFromVector<StringType, std::string>(values, &array);

  StringArrayFlightSqlAccessor<CDataType_CHAR, char> accessor(array.get());

  size_t max_str_len = 8;
  std::vector<char> buffer(values.size() * max_str_len);
  std::vector<ssize_t> str_len_buffer(values.size());

  ColumnBinding binding(CDataType_CHAR, 0, 0, buffer.data(), max_str_len,
                        str_len_buffer.data());

  std::stringstream ss;
  int64_t value_offset = 0;

  // Construct the whole string by concatenating smaller chunks from
  // GetColumnarData
  Diagnostics diagnostics("Foo", "Foo", OdbcVersion::V_3);
  do {
    diagnostics.Clear();
    int64_t original_value_offset = value_offset;
    ASSERT_EQ(1, accessor.GetColumnarData(&binding, 0, 1, value_offset, true, diagnostics,
                                          nullptr));
    ASSERT_EQ(values[0].length() - original_value_offset, str_len_buffer[0]);

    ss << buffer.data();
  } while (value_offset < static_cast<int64_t>(values[0].length()) && value_offset != -1);

  ASSERT_EQ(values[0], ss.str());
}

TEST(StringArrayAccessor, Test_CDataType_WCHAR_Basic) {
  std::vector<std::string> values = {"foo", "barx", "baz123"};
  std::shared_ptr<Array> array;
  ArrayFromVector<StringType, std::string>(values, &array);

  auto accessor = CreateWCharStringArrayAccessor(array.get());

  size_t max_str_len = 64;
  std::vector<uint8_t> buffer(values.size() * max_str_len);
  std::vector<ssize_t> str_len_buffer(values.size());

  ColumnBinding binding(CDataType_WCHAR, 0, 0, buffer.data(), max_str_len,
                        str_len_buffer.data());

  int64_t value_offset = 0;
  Diagnostics diagnostics("Foo", "Foo", OdbcVersion::V_3);
  ASSERT_EQ(values.size(),
            accessor->GetColumnarData(&binding, 0, values.size(), value_offset, false,
                                      diagnostics, nullptr));

  for (size_t i = 0; i < values.size(); ++i) {
    ASSERT_EQ(values[i].length() * GetSqlWCharSize(), str_len_buffer[i]);
    std::vector<uint8_t> expected;
    Utf8ToWcs(values[i].c_str(), &expected);
    uint8_t* start = buffer.data() + i * max_str_len;
    auto actual = std::vector<uint8_t>(start, start + str_len_buffer[i]);
    ASSERT_EQ(expected, actual);
  }
}

TEST(StringArrayAccessor, Test_CDataType_WCHAR_Truncation) {
  std::vector<std::string> values = {"ABCDEFA"};
  std::shared_ptr<Array> array;
  ArrayFromVector<StringType, std::string>(values, &array);

  auto accessor = CreateWCharStringArrayAccessor(array.get());

  size_t max_str_len = 8;
  std::vector<uint8_t> buffer(values.size() * max_str_len);
  std::vector<ssize_t> str_len_buffer(values.size());

  ColumnBinding binding(CDataType_WCHAR, 0, 0, buffer.data(), max_str_len,
                        str_len_buffer.data());

  int64_t value_offset = 0;

  // Construct the whole string by concatenating smaller chunks from
  // GetColumnarData
  std::vector<uint8_t> finalStr;
  Diagnostics diagnostics("Dummy", "Dummy", OdbcVersion::V_3);
  do {
    int64_t original_value_offset = value_offset;
    ASSERT_EQ(1, accessor->GetColumnarData(&binding, 0, 1, value_offset, true,
                                           diagnostics, nullptr));
    ASSERT_EQ(values[0].length() * GetSqlWCharSize() - original_value_offset,
              str_len_buffer[0]);

    size_t length = value_offset - original_value_offset;
    if (value_offset == -1) {
      length = buffer.size();
    }
    finalStr.insert(finalStr.end(), buffer.data(), buffer.data() + length);
  } while (value_offset < static_cast<int64_t>(values[0].length() * GetSqlWCharSize()) &&
           value_offset != -1);

  // Trim final null bytes
  finalStr.resize(values[0].length() * GetSqlWCharSize());

  std::vector<uint8_t> expected;
  Utf8ToWcs(values[0].c_str(), &expected);
  ASSERT_EQ(expected, finalStr);
}

// Regression test: If the system finds text it can’t read, it should not
// stop downloading all the data. It should replace the unreadable text with
// (U+FFFD) for the invalid byte sequence instead.
TEST(StringArrayAccessor, Test_CDataType_WCHAR_InvalidUtf8) {
  // Ex: "COTE D'IVOIRE" with the 'O' in COTE written as the Latin-1 byte for
  // 'O-circumflex' (0xd4), which is not a valid UTF-8 lead or continuation
  // byte on its own.
  std::string invalid_utf8 = "C";
  invalid_utf8.push_back(static_cast<char>(0xd4));  // 'O-circumflex'
  invalid_utf8 += "TE D'IVOIRE";

  std::vector<std::string> values = {invalid_utf8};
  std::shared_ptr<Array> array;
  ArrayFromVector<StringType, std::string>(values, &array);

  auto accessor = CreateWCharStringArrayAccessor(array.get());

  size_t max_str_len = 64;
  std::vector<uint8_t> buffer(values.size() * max_str_len);
  std::vector<ssize_t> str_len_buffer(values.size());

  ColumnBinding binding(CDataType_WCHAR, 0, 0, buffer.data(), max_str_len,
                        str_len_buffer.data());

  int64_t value_offset = 0;
  Diagnostics diagnostics("Foo", "Foo", OdbcVersion::V_3);

  // Must not throw and must still return the row.
  ASSERT_EQ(1, accessor->GetColumnarData(&binding, 0, values.size(), value_offset, false,
                                         diagnostics, nullptr));

  std::vector<uint8_t> expected;
  Utf8ToWcs("C\xEF\xBF\xBDTE D'IVOIRE", &expected);
  auto actual = std::vector<uint8_t>(buffer.data(), buffer.data() + str_len_buffer[0]);
  ASSERT_EQ(expected, actual);
}

}  // namespace arrow::flight::sql::odbc
