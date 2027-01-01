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

#include "arrow/flight/sql/odbc/odbc_impl/flight_sql_connection.h"

#include "arrow/flight/sql/odbc/odbc_impl/platform.h"
#include "arrow/flight/sql/server.h"
#include "arrow/flight/types.h"
#include "arrow/testing/gtest_util.h"
#include "gtest/gtest.h"

#include <optional>

namespace arrow::flight::sql::odbc {

TEST(AttributeTests, SetAndGetAttribute) {
  FlightSqlConnection connection(OdbcVersion::V_3);
  connection.SetClosed(false);

  connection.SetAttribute(Connection::CONNECTION_TIMEOUT, static_cast<uint32_t>(200));
  const std::optional<Connection::Attribute> first_value =
      connection.GetAttribute(Connection::CONNECTION_TIMEOUT);

  EXPECT_TRUE(first_value);

  EXPECT_EQ(static_cast<uint32_t>(200), boost::get<uint32_t>(*first_value));

  connection.SetAttribute(Connection::CONNECTION_TIMEOUT, static_cast<uint32_t>(300));

  const std::optional<Connection::Attribute> change_value =
      connection.GetAttribute(Connection::CONNECTION_TIMEOUT);

  EXPECT_TRUE(change_value);
  EXPECT_EQ(static_cast<uint32_t>(300), boost::get<uint32_t>(*change_value));

  connection.Close();
}

TEST(AttributeTests, GetAttributeWithoutSetting) {
  FlightSqlConnection connection(OdbcVersion::V_3);

  const std::optional<Connection::Attribute> optional =
      connection.GetAttribute(Connection::CONNECTION_TIMEOUT);
  connection.SetClosed(false);

  EXPECT_EQ(0, boost::get<uint32_t>(*optional));

  connection.Close();
}

TEST(MetadataSettingsTest, StringColumnLengthTest) {
  FlightSqlConnection connection(OdbcVersion::V_3);
  connection.SetClosed(false);

  const int32_t expected_string_column_length = 100000;

  const Connection::ConnPropertyMap properties = {
      {std::string(FlightSqlConnection::HOST), "localhost"},        // expect not used
      {std::string(FlightSqlConnection::PORT), "32010"},            // expect not used
      {std::string(FlightSqlConnection::USE_ENCRYPTION), "false"},  // expect not used
      {std::string(FlightSqlConnection::STRING_COLUMN_LENGTH),
       std::to_string(expected_string_column_length)},
  };

  const std::optional<int32_t> actual_string_column_length =
      connection.GetStringColumnLength(properties);

  EXPECT_TRUE(actual_string_column_length);
  EXPECT_EQ(expected_string_column_length, *actual_string_column_length);

  connection.Close();
}

TEST(MetadataSettingsTest, UseWideCharTest) {
  FlightSqlConnection connection(OdbcVersion::V_3);
  connection.SetClosed(false);

  const Connection::ConnPropertyMap properties1 = {
      {std::string(FlightSqlConnection::USE_WIDE_CHAR), "true"},
  };
  const Connection::ConnPropertyMap properties2 = {
      {std::string(FlightSqlConnection::USE_WIDE_CHAR), "false"},
  };

  EXPECT_EQ(true, connection.GetUseWideChar(properties1));
  EXPECT_EQ(false, connection.GetUseWideChar(properties2));

  connection.Close();
}

TEST(MetadataSettingsTest, UseMacOSEncodingTest) {
  FlightSqlConnection connection(OdbcVersion::V_3);
  connection.SetClosed(false);

  const Connection::ConnPropertyMap default_properties = {};
  const Connection::ConnPropertyMap properties1 = {
      {std::string(FlightSqlConnection::USE_MACOS_ENCODING), "true"},
  };
  const Connection::ConnPropertyMap properties2 = {
      {std::string(FlightSqlConnection::USE_MACOS_ENCODING), "false"},
  };

  EXPECT_EQ(false, connection.GetUseMacOSEncoding(default_properties));
  EXPECT_EQ(true, connection.GetUseMacOSEncoding(properties1));
  EXPECT_EQ(false, connection.GetUseMacOSEncoding(properties2));

  connection.Close();
}

TEST(BuildLocationTests, ForTcp) {
  std::vector<std::string_view> missing_attr;
  Connection::ConnPropertyMap properties = {
      {std::string(FlightSqlConnection::HOST), "localhost"},
      {std::string(FlightSqlConnection::PORT), "32010"},
      {std::string(FlightSqlConnection::USE_ENCRYPTION), "false"},
  };

  const std::shared_ptr<FlightSqlSslConfig>& ssl_config =
      LoadFlightSslConfigs(properties);

  const Location& actual_location1 =
      FlightSqlConnection::BuildLocation(properties, missing_attr, ssl_config);
  const Location& actual_location2 = FlightSqlConnection::BuildLocation(
      {
          {std::string(FlightSqlConnection::HOST), "localhost"},
          {std::string(FlightSqlConnection::PORT), "32011"},
      },
      missing_attr, ssl_config);

  Location expected_location;
  ASSERT_TRUE(Location::ForGrpcTcp("localhost", 32010).Value(&expected_location).ok());
  ASSERT_EQ(expected_location, actual_location1);
  ASSERT_NE(expected_location, actual_location2);
}

TEST(BuildLocationTests, ForTls) {
  std::vector<std::string_view> missing_attr;
  Connection::ConnPropertyMap properties = {
      {std::string(FlightSqlConnection::HOST), "localhost"},
      {std::string(FlightSqlConnection::PORT), "32010"},
      {std::string(FlightSqlConnection::USE_ENCRYPTION), "1"},
  };

  const std::shared_ptr<FlightSqlSslConfig>& ssl_config =
      LoadFlightSslConfigs(properties);

  const Location& actual_location1 =
      FlightSqlConnection::BuildLocation(properties, missing_attr, ssl_config);

  Connection::ConnPropertyMap second_properties = {
      {std::string(FlightSqlConnection::HOST), "localhost"},
      {std::string(FlightSqlConnection::PORT), "32011"},
      {std::string(FlightSqlConnection::USE_ENCRYPTION), "1"},
  };

  const std::shared_ptr<FlightSqlSslConfig>& second_ssl_config =
      LoadFlightSslConfigs(properties);

  const Location& actual_location2 =
      FlightSqlConnection::BuildLocation(second_properties, missing_attr, ssl_config);

  Location expected_location;
  ASSERT_TRUE(Location::ForGrpcTls("localhost", 32010).Value(&expected_location).ok());
  ASSERT_EQ(expected_location, actual_location1);
  ASSERT_NE(expected_location, actual_location2);
}

TEST(PopulateCallOptionsTest, ConnectionTimeout) {
  FlightSqlConnection connection(OdbcVersion::V_3);
  connection.SetClosed(false);

  // Expect default timeout to be -1
  ASSERT_EQ(TimeoutDuration{-1.0},
            connection.PopulateCallOptions(Connection::ConnPropertyMap()).timeout);

  connection.SetAttribute(Connection::CONNECTION_TIMEOUT, static_cast<uint32_t>(10));
  ASSERT_EQ(TimeoutDuration{10.0},
            connection.PopulateCallOptions(Connection::ConnPropertyMap()).timeout);
}

TEST(PopulateCallOptionsTest, GenericOption) {
  FlightSqlConnection connection(OdbcVersion::V_3);
  connection.SetClosed(false);

  Connection::ConnPropertyMap properties;
  properties["Foo"] = "Bar";
  auto options = connection.PopulateCallOptions(properties);
  auto headers = options.headers;
  ASSERT_EQ(1, headers.size());

  // Header name must be lower-case because gRPC will crash if it is not lower-case.
  ASSERT_EQ("foo", headers[0].first);

  // Header value should preserve case.
  ASSERT_EQ("Bar", headers[0].second);
}

TEST(PopulateCallOptionsTest, GenericOptionWithSpaces) {
  FlightSqlConnection connection(OdbcVersion::V_3);
  connection.SetClosed(false);

  Connection::ConnPropertyMap properties;
  properties["Persist Security Info"] = "False";
  auto options = connection.PopulateCallOptions(properties);
  auto headers = options.headers;
  // Header names with spaces must be omitted or gRPC will crash.
  ASSERT_TRUE(headers.empty());
}

TEST(PopulateCallOptionsTest, CatalogIsExcludedFromGenericHeaders) {
  FlightSqlConnection connection(OdbcVersion::V_3);
  connection.SetClosed(false);

  Connection::ConnPropertyMap properties;
  properties[std::string(FlightSqlConnection::CATALOG)] = "my_project";
  auto options = connection.PopulateCallOptions(properties);

  // The catalog/project property must be handled as a session option.
  ASSERT_TRUE(options.headers.empty());
}

// FlightSqlServerBase rejects session options, so connecting with `catalog` fails.
TEST(PopulateSessionOptionsTest, FailedConnectLeavesConnectionClosed) {
  ASSERT_OK_AND_ASSIGN(auto location, Location::ForGrpcTcp("localhost", 0));
  FlightSqlServerBase server;
  ASSERT_OK(server.Init(FlightServerOptions(location)));

  FlightSqlConnection connection(OdbcVersion::V_3);
  Connection::ConnPropertyMap properties = {
      {std::string(FlightSqlConnection::HOST), "localhost"},
      {std::string(FlightSqlConnection::PORT), std::to_string(server.port())},
      {std::string(FlightSqlConnection::USE_ENCRYPTION), "false"},
      {std::string(FlightSqlConnection::CATALOG), "catalog"}};
  std::vector<std::string_view> missing_attr;
  EXPECT_THROW(connection.Connect(properties, missing_attr), DriverException);
  EXPECT_THROW(connection.Close(), DriverException);

  ASSERT_OK(server.Shutdown());
  ASSERT_OK(server.Wait());
}

TEST(PopulateSessionOptionsTest, NoCatalogPropertyIsNoOp) {
  FlightSqlConnection connection(OdbcVersion::V_3);
  connection.SetClosed(false);

  // No CATALOG property set: this must not attempt to use the (unset)
  // Flight SQL client.
  ASSERT_NO_THROW(connection.PopulateSessionOptions(Connection::ConnPropertyMap()));
}

TEST(PopulateSessionOptionsTest, EmptyCatalogPropertyIsNoOp) {
  FlightSqlConnection connection(OdbcVersion::V_3);
  connection.SetClosed(false);

  Connection::ConnPropertyMap properties;
  properties[std::string(FlightSqlConnection::CATALOG)] = "";
  ASSERT_NO_THROW(connection.PopulateSessionOptions(properties));
}

}  // namespace arrow::flight::sql::odbc
