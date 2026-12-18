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

// flight_sql_connection.h needs to be included first due to conflicts with windows.h
#include "arrow/flight/sql/odbc/odbc_impl/flight_sql_connection.h"

#include "arrow/flight/sql/odbc/odbc_impl/config/connection_string_parser.h"

#include "gtest/gtest.h"

namespace arrow::flight::sql::odbc {
namespace config {

// GH-56035
TEST(ConnectionStringParserTest, ParsesValueWithEmbeddedEquals) {
  Configuration config;
  ConnectionStringParser parser(config);
  parser.ParseConnectionString("driver={x};token=abc++def==;port=1234");

  EXPECT_EQ("x", config.Get("driver"));
  EXPECT_EQ("abc++def==", config.Get("token"));
  EXPECT_EQ("1234", config.Get("port"));
}

TEST(ConnectionStringParserTest, ParsesNormalKeyValuePairs) {
  Configuration config;
  ConnectionStringParser parser(config);
  parser.ParseConnectionString("host=localhost;uid=user;pwd=secret");

  EXPECT_EQ("localhost", config.Get("host"));
  EXPECT_EQ("user", config.Get("uid"));
  EXPECT_EQ("secret", config.Get("pwd"));
}

TEST(ConnectionStringParserTest, StripsBracesWrappedValue) {
  Configuration config;
  ConnectionStringParser parser(config);
  parser.ParseConnectionString("driver={Apache Arrow Flight SQL};pwd={a=b}");

  EXPECT_EQ("Apache Arrow Flight SQL", config.Get("driver"));
  EXPECT_EQ("a=b", config.Get("pwd"));
}

TEST(ConnectionStringParserTest, ParsesConfigAttributesNulDelimited) {
  Configuration config;
  ConnectionStringParser parser(config);
  const char attrs[] = "driver=x\0token=abc++def==\0port=1234\0";
  parser.ParseConfigAttributes(attrs);

  EXPECT_EQ("x", config.Get("driver"));
  EXPECT_EQ("abc++def==", config.Get("token"));
  EXPECT_EQ("1234", config.Get("port"));
}

// The wide attribute list passed to ConfigDSNW is NUL-separated and
// double-NUL-terminated. Converting it must keep every attribute, not stop at the first
// NUL.
TEST(ConnectionStringParserTest, ParsesWideConfigAttributesNulDelimited) {
  Configuration config;
  ConnectionStringParser parser(config);
  const wchar_t wattrs[] = L"driver=x\0token=abc++def==\0port=1234\0";

  auto attributes_result = WideConfigAttributesToUTF8(wattrs);
  ASSERT_TRUE(attributes_result.ok()) << attributes_result.status().ToString();
  const std::string attributes = attributes_result.MoveValueUnsafe();

  const std::string expected("driver=x\0token=abc++def==\0port=1234\0\0", 37);
  EXPECT_EQ(expected, attributes);

  parser.ParseConfigAttributes(attributes.c_str());

  EXPECT_EQ("x", config.Get("driver"));
  EXPECT_EQ("abc++def==", config.Get("token"));
  EXPECT_EQ("1234", config.Get("port"));
}

TEST(ConnectionStringParserTest, ConvertsEmptyWideConfigAttributes) {
  const wchar_t wattrs[] = L"\0";
  auto attributes_result = WideConfigAttributesToUTF8(wattrs);
  ASSERT_TRUE(attributes_result.ok()) << attributes_result.status().ToString();
  EXPECT_EQ(std::string("\0\0", 2), attributes_result.MoveValueUnsafe());

  auto null_result = WideConfigAttributesToUTF8(nullptr);
  ASSERT_TRUE(null_result.ok()) << null_result.status().ToString();
  EXPECT_EQ(std::string("\0\0", 2), null_result.MoveValueUnsafe());
}

TEST(ConnectionStringParserTest, EmptyValueDoesNotCrash) {
  Configuration config;
  ConnectionStringParser parser(config);
  parser.ParseConnectionString("host=localhost;token=;port=32010");

  EXPECT_EQ("localhost", config.Get("host"));
  EXPECT_FALSE(config.IsSet("token"));
  EXPECT_EQ("32010", config.Get("port"));
}

}  // namespace config
}  // namespace arrow::flight::sql::odbc
