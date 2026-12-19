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

#include "arrow/flight/sql/odbc/odbc_impl/config/connection_string_parser.h"

#include "arrow/flight/sql/odbc/odbc_impl/config/configuration.h"
#include "arrow/flight/sql/odbc/odbc_impl/flight_sql_connection.h"

#include "gtest/gtest.h"

namespace arrow::flight::sql::odbc {
namespace config {

TEST(ConnectionStringParserTest, TokenWithDoublePlus) {
  Configuration cfg;
  ConnectionStringParser parser(cfg);

  parser.ParseConnectionString(
      "driver={Apache Arrow Flight SQL ODBC Driver};host=localhost;port=443;"
      "token=abc++def;");

  EXPECT_EQ("abc++def", cfg.Get(FlightSqlConnection::TOKEN));
  EXPECT_EQ("localhost", cfg.Get(FlightSqlConnection::HOST));
  EXPECT_EQ("443", cfg.Get(FlightSqlConnection::PORT));
}

TEST(ConnectionStringParserTest, TokenWithEmbeddedEqualsFromBase64Padding) {
  Configuration cfg;
  ConnectionStringParser parser(cfg);

  // A base64-encoded PAT commonly ends in '=' or '==' padding. The value's
  // embedded '=' must not be mistaken for the key/value separator.
  parser.ParseConnectionString(
      "driver={Apache Arrow Flight SQL ODBC Driver};host=localhost;port=443;"
      "token=abc++def==;");

  EXPECT_EQ("abc++def==", cfg.Get(FlightSqlConnection::TOKEN));
  EXPECT_EQ("localhost", cfg.Get(FlightSqlConnection::HOST));
  EXPECT_EQ("443", cfg.Get(FlightSqlConnection::PORT));
}

TEST(ConnectionStringParserTest, MultipleValuesWithEmbeddedEquals) {
  Configuration cfg;
  ConnectionStringParser parser(cfg);

  parser.ParseConnectionString("uid=a=b;pwd=c=d==;");

  EXPECT_EQ("a=b", cfg.Get(FlightSqlConnection::UID));
  EXPECT_EQ("c=d==", cfg.Get(FlightSqlConnection::PWD));
}

}  // namespace config
}  // namespace arrow::flight::sql::odbc
