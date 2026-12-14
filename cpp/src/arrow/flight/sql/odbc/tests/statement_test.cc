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
#include "arrow/flight/sql/odbc/tests/odbc_test_suite.h"

#include "arrow/flight/sql/odbc/odbc_impl/platform.h"

#include <sql.h>
#include <sqltypes.h>
#include <sqlucode.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <limits>
#include <thread>

#include <gmock/gmock.h>
#include <gtest/gtest.h>

namespace arrow::flight::sql::odbc {

template <typename T>
class StatementTest : public T {};

class StatementMockTest : public FlightSQLODBCMockTestBase {};
class StatementRemoteTest : public FlightSQLODBCRemoteTestBase {};
using TestTypes = ::testing::Types<StatementMockTest, StatementRemoteTest>;
TYPED_TEST_SUITE(StatementTest, TestTypes);

TYPED_TEST(StatementTest, TestSQLExecDirectSimpleQuery) {
  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT 1;");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  SQLINTEGER val;

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 1, SQL_C_LONG, &val, 0, nullptr));
  // Verify 1 is returned
  EXPECT_EQ(1, val);

  ASSERT_EQ(SQL_NO_DATA, SQLFetch(this->stmt));

#ifdef __APPLE__
  // With iODBC we expect SQL_SUCCESS and the buffer unchanged in this situation.
  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 1, SQL_C_LONG, &val, 0, nullptr));
  EXPECT_EQ(1, val);
#else
  ASSERT_EQ(SQL_ERROR, SQLGetData(this->stmt, 1, SQL_C_LONG, &val, 0, nullptr));
  // Invalid cursor state
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorState24000);
#endif
}

TYPED_TEST(StatementTest, TestSQLExecDirectInvalidQuery) {
  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT;");

  ASSERT_EQ(SQL_ERROR, SQLExecDirect(this->stmt, wsql, wsql_len));
  // ODBC provides generic error code HY000 to all statement errors
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateHY000);
}

TYPED_TEST(StatementTest, TestSQLExecuteSimpleQuery) {
  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT 1;");

  ASSERT_EQ(SQL_SUCCESS, SQLPrepare(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLExecute(this->stmt));

  // Fetch data
  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  SQLINTEGER val;
  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 1, SQL_C_LONG, &val, 0, nullptr));

  // Verify 1 is returned
  EXPECT_EQ(1, val);

  ASSERT_EQ(SQL_NO_DATA, SQLFetch(this->stmt));

#ifdef __APPLE__
  // With iODBC we expect SQL_SUCCESS and the buffer unchanged in this situation.
  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 1, SQL_C_LONG, &val, 0, nullptr));
  EXPECT_EQ(1, val);
#else
  ASSERT_EQ(SQL_ERROR, SQLGetData(this->stmt, 1, SQL_C_LONG, &val, 0, nullptr));
  // Invalid cursor state
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorState24000);
#endif
}

TYPED_TEST(StatementTest, TestSQLPrepareInvalidQuery) {
  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT;");

  ASSERT_EQ(SQL_ERROR, SQLPrepare(this->stmt, wsql, wsql_len));
  // ODBC provides generic error code HY000 to all statement errors
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateHY000);

  ASSERT_EQ(SQL_ERROR, SQLExecute(this->stmt));
  // Verify function sequence error state is returned
#ifdef __APPLE__
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateS1010);
#else
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateHY010);
#endif  // __APPLE__
}

TYPED_TEST(StatementTest, TestSQLExecDirectDataQuery) {
  std::wstring wsql = this->GetQueryAllDataTypes();
  std::vector<SQLWCHAR> sql0(wsql.begin(), wsql.end());

  ASSERT_EQ(SQL_SUCCESS,
            SQLExecDirect(this->stmt, &sql0[0], static_cast<SQLINTEGER>(sql0.size())));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  // Numeric Types

  // Signed Tiny Int
  int8_t stiny_int_val;
  SQLLEN buf_len = sizeof(stiny_int_val);
  SQLLEN ind;

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 1, SQL_C_STINYINT, &stiny_int_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<int8_t>::min(), stiny_int_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 2, SQL_C_STINYINT, &stiny_int_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<int8_t>::max(), stiny_int_val);

  // Unsigned Tiny Int
  uint8_t utiny_int_val;
  buf_len = sizeof(utiny_int_val);
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 3, SQL_C_UTINYINT, &utiny_int_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<uint8_t>::min(), utiny_int_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 4, SQL_C_UTINYINT, &utiny_int_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<uint8_t>::max(), utiny_int_val);

  // Signed Small Int
  int16_t ssmall_int_val;
  buf_len = sizeof(ssmall_int_val);
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 5, SQL_C_SSHORT, &ssmall_int_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<int16_t>::min(), ssmall_int_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 6, SQL_C_SSHORT, &ssmall_int_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<int16_t>::max(), ssmall_int_val);

  // Unsigned Small Int
  uint16_t usmall_int_val;
  buf_len = sizeof(usmall_int_val);
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 7, SQL_C_USHORT, &usmall_int_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<uint16_t>::min(), usmall_int_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 8, SQL_C_USHORT, &usmall_int_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<uint16_t>::max(), usmall_int_val);

  // Signed Integer
  SQLINTEGER slong_val;
  buf_len = sizeof(slong_val);
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 9, SQL_C_SLONG, &slong_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLINTEGER>::min(), slong_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 10, SQL_C_SLONG, &slong_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLINTEGER>::max(), slong_val);

  // Unsigned Integer
  SQLUINTEGER ulong_val;
  buf_len = sizeof(ulong_val);
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 11, SQL_C_ULONG, &ulong_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLUINTEGER>::min(), ulong_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 12, SQL_C_ULONG, &ulong_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLUINTEGER>::max(), ulong_val);

  // Signed Big Int
  SQLBIGINT sbig_int_val;
  buf_len = sizeof(sbig_int_val);
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 13, SQL_C_SBIGINT, &sbig_int_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLBIGINT>::min(), sbig_int_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 14, SQL_C_SBIGINT, &sbig_int_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLBIGINT>::max(), sbig_int_val);

  // Unsigned Big Int
  SQLUBIGINT ubig_int_val;
  buf_len = sizeof(ubig_int_val);
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 15, SQL_C_UBIGINT, &ubig_int_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLUBIGINT>::min(), ubig_int_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 16, SQL_C_UBIGINT, &ubig_int_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLUBIGINT>::max(), ubig_int_val);

  // Decimal
  SQL_NUMERIC_STRUCT decimal_val;
  memset(&decimal_val, 0, sizeof(decimal_val));
  buf_len = sizeof(SQL_NUMERIC_STRUCT);
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 17, SQL_C_NUMERIC, &decimal_val, buf_len, &ind));
  // Check for negative decimal_val value
  EXPECT_EQ(0, decimal_val.sign);
  EXPECT_EQ(0, decimal_val.scale);
  EXPECT_EQ(38, decimal_val.precision);
  EXPECT_THAT(decimal_val.val, ::testing::ElementsAre(0xFF, 0xC9, 0x9A, 0x3B, 0, 0, 0, 0,
                                                      0, 0, 0, 0, 0, 0, 0, 0));

  memset(&decimal_val, 0, sizeof(decimal_val));
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 18, SQL_C_NUMERIC, &decimal_val, buf_len, &ind));
  // Check for positive decimal_val value
  EXPECT_EQ(1, decimal_val.sign);
  EXPECT_EQ(0, decimal_val.scale);
  EXPECT_EQ(38, decimal_val.precision);
  EXPECT_THAT(decimal_val.val, ::testing::ElementsAre(0xFF, 0xC9, 0x9A, 0x3B, 0, 0, 0, 0,
                                                      0, 0, 0, 0, 0, 0, 0, 0));

  // Float
  float float_val;
  buf_len = sizeof(float_val);
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 19, SQL_C_FLOAT, &float_val, buf_len, &ind));
  // Get minimum negative float value
  EXPECT_EQ(-std::numeric_limits<float>::max(), float_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 20, SQL_C_FLOAT, &float_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<float>::max(), float_val);

  // Double
  SQLDOUBLE double_val;
  buf_len = sizeof(double_val);
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 21, SQL_C_DOUBLE, &double_val, buf_len, &ind));
  // Get minimum negative double value
  EXPECT_EQ(-std::numeric_limits<SQLDOUBLE>::max(), double_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 22, SQL_C_DOUBLE, &double_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLDOUBLE>::max(), double_val);

  // Bit
  bool bit_val;
  buf_len = sizeof(bit_val);
  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 23, SQL_C_BIT, &bit_val, buf_len, &ind));
  EXPECT_EQ(false, bit_val);

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 24, SQL_C_BIT, &bit_val, buf_len, &ind));
  EXPECT_EQ(true, bit_val);

  // Characters

  // Char
  SQLCHAR char_val[2];
  buf_len = sizeof(SQLCHAR) * 2;
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 25, SQL_C_CHAR, &char_val, buf_len, &ind));
  EXPECT_EQ('Z', char_val[0]);

  // WChar
  SQLWCHAR wchar_val[2];
  size_t wchar_size = GetSqlWCharSize();
  buf_len = wchar_size * 2;
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 26, SQL_C_WCHAR, &wchar_val, buf_len, &ind));
  EXPECT_EQ(L'你', wchar_val[0]);

  // WVarchar
  SQLWCHAR wvarchar_val[3];
  buf_len = wchar_size * 3;
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 27, SQL_C_WCHAR, &wvarchar_val, buf_len, &ind));
  EXPECT_EQ(L'你', wvarchar_val[0]);
  EXPECT_EQ(L'好', wvarchar_val[1]);

  // varchar
  SQLCHAR varchar_val[4];
  buf_len = sizeof(SQLCHAR) * 4;
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 28, SQL_C_CHAR, &varchar_val, buf_len, &ind));
  EXPECT_EQ('X', varchar_val[0]);
  EXPECT_EQ('Y', varchar_val[1]);
  EXPECT_EQ('Z', varchar_val[2]);

  // Date and Timestamp

  // Date
  SQL_DATE_STRUCT date_var{};
  buf_len = sizeof(date_var);
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 29, SQL_C_TYPE_DATE, &date_var, buf_len, &ind));
  // Check min values for date. Min valid year is 1400.
  EXPECT_EQ(1, date_var.day);
  EXPECT_EQ(1, date_var.month);
  EXPECT_EQ(1400, date_var.year);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 30, SQL_C_TYPE_DATE, &date_var, buf_len, &ind));
  // Check max values for date. Max valid year is 9999.
  EXPECT_EQ(31, date_var.day);
  EXPECT_EQ(12, date_var.month);
  EXPECT_EQ(9999, date_var.year);

  // Timestamp
  SQL_TIMESTAMP_STRUCT timestamp_var{};
  buf_len = sizeof(timestamp_var);
  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 31, SQL_C_TYPE_TIMESTAMP, &timestamp_var,
                                    buf_len, &ind));
  // Check min values for date. Min valid year is 1400.
  EXPECT_EQ(1, timestamp_var.day);
  EXPECT_EQ(1, timestamp_var.month);
  EXPECT_EQ(1400, timestamp_var.year);
  EXPECT_EQ(0, timestamp_var.hour);
  EXPECT_EQ(0, timestamp_var.minute);
  EXPECT_EQ(0, timestamp_var.second);
  EXPECT_EQ(0, timestamp_var.fraction);

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 32, SQL_C_TYPE_TIMESTAMP, &timestamp_var,
                                    buf_len, &ind));
  // Check max values for date. Max valid year is 9999.
  EXPECT_EQ(31, timestamp_var.day);
  EXPECT_EQ(12, timestamp_var.month);
  EXPECT_EQ(9999, timestamp_var.year);
  EXPECT_EQ(23, timestamp_var.hour);
  EXPECT_EQ(59, timestamp_var.minute);
  EXPECT_EQ(59, timestamp_var.second);
  EXPECT_EQ(0, timestamp_var.fraction);
}

TEST_F(StatementRemoteTest, TestSQLExecDirectTimeQuery) {
  // Mock server test is skipped due to limitation on the mock server.
  // Time type from mock server does not include the fraction

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql,
                              LR"(
    SELECT CAST(TIME '00:00:00' AS TIME) AS time_min,
           CAST(TIME '23:59:59' AS TIME) AS time_max;
    )");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  SQL_TIME_STRUCT time_var{};
  SQLLEN buf_len = sizeof(time_var);
  SQLLEN ind;

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 1, SQL_C_TYPE_TIME, &time_var, buf_len, &ind));
  // Check min values for time.
  EXPECT_EQ(0, time_var.hour);
  EXPECT_EQ(0, time_var.minute);
  EXPECT_EQ(0, time_var.second);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 2, SQL_C_TYPE_TIME, &time_var, buf_len, &ind));
  // Check max values for time.
  EXPECT_EQ(23, time_var.hour);
  EXPECT_EQ(59, time_var.minute);
  EXPECT_EQ(59, time_var.second);
}

TEST_F(StatementMockTest, TestSQLExecDirectVarbinaryQuery) {
  // Have binary test on mock test base as remote test servers tend to have different
  // formats for binary data

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT X'ABCDEF' AS c_varbinary;");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  // varbinary
  std::vector<int8_t> varbinary_val(3);
  SQLLEN buf_len = varbinary_val.size();
  SQLLEN ind;
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 1, SQL_C_BINARY, &varbinary_val[0], buf_len, &ind));
  EXPECT_EQ(static_cast<char>('\xAB'), static_cast<char>(varbinary_val[0]));
  EXPECT_EQ(static_cast<char>('\xCD'), static_cast<char>(varbinary_val[1]));
  EXPECT_EQ(static_cast<char>('\xEF'), static_cast<char>(varbinary_val[2]));
}

// Tests with SQL_C_DEFAULT as the target type

TEST_F(StatementRemoteTest, TestSQLExecDirectDataQueryDefaultType) {
  // Test with default types. Only testing target types supported by server.

  std::wstring wsql = this->GetQueryAllDataTypes();
  std::vector<SQLWCHAR> sql0(wsql.begin(), wsql.end());

  ASSERT_EQ(SQL_SUCCESS,
            SQLExecDirect(this->stmt, &sql0[0], static_cast<SQLINTEGER>(sql0.size())));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  // Numeric Types
  // Signed Integer
  SQLINTEGER slong_val;
  SQLLEN buf_len = sizeof(slong_val);
  SQLLEN ind;

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 9, SQL_C_DEFAULT, &slong_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLINTEGER>::min(), slong_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 10, SQL_C_DEFAULT, &slong_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLINTEGER>::max(), slong_val);

  // Signed Big Int
  SQLBIGINT sbig_int_val;
  buf_len = sizeof(sbig_int_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 13, SQL_C_DEFAULT, &sbig_int_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLBIGINT>::min(), sbig_int_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 14, SQL_C_DEFAULT, &sbig_int_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLBIGINT>::max(), sbig_int_val);

  // Decimal
  SQL_NUMERIC_STRUCT decimal_val;
  memset(&decimal_val, 0, sizeof(decimal_val));
  buf_len = sizeof(SQL_NUMERIC_STRUCT);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 17, SQL_C_DEFAULT, &decimal_val, buf_len, &ind));
  // Check for negative decimal_val value
  EXPECT_EQ(0, decimal_val.sign);
  EXPECT_EQ(0, decimal_val.scale);
  EXPECT_EQ(38, decimal_val.precision);
  EXPECT_THAT(decimal_val.val, ::testing::ElementsAre(0xFF, 0xC9, 0x9A, 0x3B, 0, 0, 0, 0,
                                                      0, 0, 0, 0, 0, 0, 0, 0));

  memset(&decimal_val, 0, sizeof(decimal_val));
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 18, SQL_C_DEFAULT, &decimal_val, buf_len, &ind));
  // Check for positive decimal_val value
  EXPECT_EQ(1, decimal_val.sign);
  EXPECT_EQ(0, decimal_val.scale);
  EXPECT_EQ(38, decimal_val.precision);
  EXPECT_THAT(decimal_val.val, ::testing::ElementsAre(0xFF, 0xC9, 0x9A, 0x3B, 0, 0, 0, 0,
                                                      0, 0, 0, 0, 0, 0, 0, 0));

  // Float
  float float_val;
  buf_len = sizeof(float_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 19, SQL_C_DEFAULT, &float_val, buf_len, &ind));
  // Get minimum negative float value
  EXPECT_EQ(-std::numeric_limits<float>::max(), float_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 20, SQL_C_DEFAULT, &float_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<float>::max(), float_val);

  // Double
  SQLDOUBLE double_val;
  buf_len = sizeof(double_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 21, SQL_C_DEFAULT, &double_val, buf_len, &ind));
  // Get minimum negative double value
  EXPECT_EQ(-std::numeric_limits<SQLDOUBLE>::max(), double_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 22, SQL_C_DEFAULT, &double_val, buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLDOUBLE>::max(), double_val);

  // Bit
  bool bit_val;
  buf_len = sizeof(bit_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 23, SQL_C_DEFAULT, &bit_val, buf_len, &ind));
  EXPECT_EQ(false, bit_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 24, SQL_C_DEFAULT, &bit_val, buf_len, &ind));
  EXPECT_EQ(true, bit_val);

  // Characters

  // Char will be fetched as wchar by default
  SQLWCHAR wchar_val[2];
  size_t wchar_size = GetSqlWCharSize();
  buf_len = wchar_size * 2;

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 25, SQL_C_DEFAULT, &wchar_val, buf_len, &ind));
  EXPECT_EQ(L'Z', wchar_val[0]);

  // WChar
  SQLWCHAR wchar_val2[2];
  buf_len = wchar_size * 2;
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 26, SQL_C_DEFAULT, &wchar_val2, buf_len, &ind));
  EXPECT_EQ(L'你', wchar_val2[0]);

  // WVarchar
  SQLWCHAR wvarchar_val[3];
  buf_len = wchar_size * 3;

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 27, SQL_C_DEFAULT, &wvarchar_val, buf_len, &ind));
  EXPECT_EQ(L'你', wvarchar_val[0]);
  EXPECT_EQ(L'好', wvarchar_val[1]);

  // Varchar will be fetched as WVarchar by default
  SQLWCHAR wvarchar_val2[4];
  buf_len = wchar_size * 4;

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 28, SQL_C_DEFAULT, &wvarchar_val2, buf_len, &ind));
  EXPECT_EQ(L'X', wvarchar_val2[0]);
  EXPECT_EQ(L'Y', wvarchar_val2[1]);
  EXPECT_EQ(L'Z', wvarchar_val2[2]);

  // Date and Timestamp

  // Date
  SQL_DATE_STRUCT date_var{};
  buf_len = sizeof(date_var);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 29, SQL_C_DEFAULT, &date_var, buf_len, &ind));
  // Check min values for date. Min valid year is 1400.
  EXPECT_EQ(1, date_var.day);
  EXPECT_EQ(1, date_var.month);
  EXPECT_EQ(1400, date_var.year);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 30, SQL_C_DEFAULT, &date_var, buf_len, &ind));
  // Check max values for date. Max valid year is 9999.
  EXPECT_EQ(31, date_var.day);
  EXPECT_EQ(12, date_var.month);
  EXPECT_EQ(9999, date_var.year);

  // Timestamp
  SQL_TIMESTAMP_STRUCT timestamp_var{};
  buf_len = sizeof(timestamp_var);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 31, SQL_C_DEFAULT, &timestamp_var, buf_len, &ind));
  // Check min values for date. Min valid year is 1400.
  EXPECT_EQ(1, timestamp_var.day);
  EXPECT_EQ(1, timestamp_var.month);
  EXPECT_EQ(1400, timestamp_var.year);
  EXPECT_EQ(0, timestamp_var.hour);
  EXPECT_EQ(0, timestamp_var.minute);
  EXPECT_EQ(0, timestamp_var.second);
  EXPECT_EQ(0, timestamp_var.fraction);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 32, SQL_C_DEFAULT, &timestamp_var, buf_len, &ind));
  // Check max values for date. Max valid year is 9999.
  EXPECT_EQ(31, timestamp_var.day);
  EXPECT_EQ(12, timestamp_var.month);
  EXPECT_EQ(9999, timestamp_var.year);
  EXPECT_EQ(23, timestamp_var.hour);
  EXPECT_EQ(59, timestamp_var.minute);
  EXPECT_EQ(59, timestamp_var.second);
  EXPECT_EQ(0, timestamp_var.fraction);
}

TEST_F(StatementRemoteTest, TestSQLExecDirectTimeQueryDefaultType) {
  // Mock server test is skipped due to limitation on the mock server.
  // Time type from mock server does not include the fraction

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql,
                              LR"(
   SELECT CAST(TIME '00:00:00' AS TIME) AS time_min,
          CAST(TIME '23:59:59' AS TIME) AS time_max;
   )");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  SQL_TIME_STRUCT time_var{};
  SQLLEN buf_len = sizeof(time_var);
  SQLLEN ind;

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 1, SQL_C_DEFAULT, &time_var, buf_len, &ind));
  // Check min values for time.
  EXPECT_EQ(0, time_var.hour);
  EXPECT_EQ(0, time_var.minute);
  EXPECT_EQ(0, time_var.second);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 2, SQL_C_DEFAULT, &time_var, buf_len, &ind));
  // Check max values for time.
  EXPECT_EQ(23, time_var.hour);
  EXPECT_EQ(59, time_var.minute);
  EXPECT_EQ(59, time_var.second);
}

TEST_F(StatementRemoteTest, TestSQLExecDirectVarbinaryQueryDefaultType) {
  // Limitation on mock test server prevents SQL_C_DEFAULT from working properly.
  // Mock server has type `DENSE_UNION` for varbinary.
  // Note that not all remote servers support "from_hex" function

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT from_hex('ABCDEF') AS c_varbinary;");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  // varbinary
  std::vector<int8_t> varbinary_val(3);
  SQLLEN buf_len = varbinary_val.size();
  SQLLEN ind;
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 1, SQL_C_DEFAULT, &varbinary_val[0], buf_len, &ind));
  EXPECT_EQ(static_cast<char>('\xAB'), static_cast<char>(varbinary_val[0]));
  EXPECT_EQ(static_cast<char>('\xCD'), static_cast<char>(varbinary_val[1]));
  EXPECT_EQ(static_cast<char>('\xEF'), static_cast<char>(varbinary_val[2]));
}

// TODO(GH-48730): Enable this test when ARD/IRD descriptor support is fully implemented
TYPED_TEST(StatementTest, DISABLED_TestGetDataPrecisionScaleUsesIRDAsDefault) {
  // Verify that SQLGetData uses IRD precision/scale as defaults when ARD values are unset
  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT CAST('123.45' AS NUMERIC) as decimal_col;");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  // Get precision and scale from IRD
  SQLLEN ird_precision = 0;
  SQLLEN ird_scale = 0;
  SQLHDESC ird = nullptr;
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetStmtAttr(this->stmt, SQL_ATTR_IMP_ROW_DESC, &ird, 0, nullptr));
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetDescField(ird, 1, SQL_DESC_PRECISION, &ird_precision, 0, nullptr));
  ASSERT_EQ(SQL_SUCCESS, SQLGetDescField(ird, 1, SQL_DESC_SCALE, &ird_scale, 0, nullptr));

  // Test with SQL_C_NUMERIC - should use IRD precision/scale
  SQL_NUMERIC_STRUCT numeric_val;
  memset(&numeric_val, 0, sizeof(numeric_val));
  SQLLEN indicator;
  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 1, SQL_C_NUMERIC, &numeric_val,
                                    sizeof(SQL_NUMERIC_STRUCT), &indicator));
  EXPECT_EQ(static_cast<SQLSMALLINT>(ird_precision), numeric_val.precision);
  EXPECT_EQ(static_cast<SQLSMALLINT>(ird_scale), numeric_val.scale);

  // Test with SQL_C_DEFAULT when ARD is unset (0) - should fall back to IRD
  // precision/scale
  SQLHDESC ard = nullptr;
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetStmtAttr(this->stmt, SQL_ATTR_APP_ROW_DESC, &ard, 0, nullptr));
  ASSERT_EQ(SQL_SUCCESS, SQLSetDescField(ard, 1, SQL_DESC_PRECISION,
                                         reinterpret_cast<SQLPOINTER>(0), 0));
  ASSERT_EQ(SQL_SUCCESS,
            SQLSetDescField(ard, 1, SQL_DESC_SCALE, reinterpret_cast<SQLPOINTER>(0), 0));

  memset(&numeric_val, 0, sizeof(numeric_val));
  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 1, SQL_C_DEFAULT, &numeric_val,
                                    sizeof(SQL_NUMERIC_STRUCT), &indicator));
  EXPECT_EQ(static_cast<SQLSMALLINT>(ird_precision), numeric_val.precision);
  EXPECT_EQ(static_cast<SQLSMALLINT>(ird_scale), numeric_val.scale);
}

// TODO(GH-48730): Enable this test when ARD/IRD descriptor support is fully implemented
TYPED_TEST(StatementTest, DISABLED_TestGetDataPrecisionScaleUsesARDWhenSet) {
  // Verify that SQLGetData uses ARD precision/scale when set, for both SQL_ARD_TYPE and
  // SQL_C_DEFAULT
  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT CAST('123.45' AS NUMERIC) as decimal_col;");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  SQLHDESC ard = nullptr;
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetStmtAttr(this->stmt, SQL_ATTR_APP_ROW_DESC, &ard, 0, nullptr));

  // Test with SQL_ARD_TYPE
  SQLSMALLINT ard_precision = 15;
  SQLSMALLINT ard_scale = 3;
  ASSERT_EQ(SQL_SUCCESS, SQLSetDescField(ard, 1, SQL_DESC_PRECISION,
                                         reinterpret_cast<SQLPOINTER>(ard_precision), 0));
  ASSERT_EQ(SQL_SUCCESS, SQLSetDescField(ard, 1, SQL_DESC_SCALE,
                                         reinterpret_cast<SQLPOINTER>(ard_scale), 0));
  ASSERT_EQ(SQL_SUCCESS, SQLSetDescField(ard, 1, SQL_DESC_TYPE,
                                         reinterpret_cast<SQLPOINTER>(SQL_C_NUMERIC), 0));

  SQL_NUMERIC_STRUCT numeric_val;
  memset(&numeric_val, 0, sizeof(numeric_val));
  SQLLEN indicator;
  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 1, SQL_ARD_TYPE, &numeric_val,
                                    sizeof(SQL_NUMERIC_STRUCT), &indicator));
  EXPECT_EQ(ard_precision, numeric_val.precision);
  EXPECT_EQ(ard_scale, numeric_val.scale);

  // Test with SQL_C_DEFAULT
  ard_precision = 20;
  ard_scale = 4;
  ASSERT_EQ(SQL_SUCCESS, SQLSetDescField(ard, 1, SQL_DESC_PRECISION,
                                         reinterpret_cast<SQLPOINTER>(ard_precision), 0));
  ASSERT_EQ(SQL_SUCCESS, SQLSetDescField(ard, 1, SQL_DESC_SCALE,
                                         reinterpret_cast<SQLPOINTER>(ard_scale), 0));

  memset(&numeric_val, 0, sizeof(numeric_val));
  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 1, SQL_C_DEFAULT, &numeric_val,
                                    sizeof(SQL_NUMERIC_STRUCT), &indicator));
  EXPECT_EQ(ard_precision, numeric_val.precision);
  EXPECT_EQ(ard_scale, numeric_val.scale);
}

TYPED_TEST(StatementTest, TestSQLExecDirectGuidQueryUnsupported) {
  // Query GUID as string as SQLite does not support GUID
  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql,
                              L"SELECT 'C77313CF-4E08-47CE-B6DF-94DD2FCF3541' AS guid;");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  SQLGUID guid_var;
  SQLLEN buf_len = sizeof(guid_var);
  SQLLEN ind;
  ASSERT_EQ(SQL_ERROR, SQLGetData(this->stmt, 1, SQL_C_GUID, &guid_var, buf_len, &ind));
  // GUID is not supported by ODBC
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateHY000);
}

TYPED_TEST(StatementTest, TestSQLExecDirectRowFetching) {
  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql,
                              LR"(
   SELECT 1 AS small_table
   UNION ALL
   SELECT 2
   UNION ALL
   SELECT 3;
 )");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  // Fetch row 1
  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  SQLINTEGER val;
  SQLLEN buf_len = sizeof(val);
  SQLLEN ind;

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 1, SQL_C_LONG, &val, buf_len, &ind));

  // Verify 1 is returned
  EXPECT_EQ(1, val);

  // Fetch row 2
  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 1, SQL_C_LONG, &val, buf_len, &ind));

  // Verify 2 is returned
  EXPECT_EQ(2, val);

  // Fetch row 3
  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 1, SQL_C_LONG, &val, buf_len, &ind));

  // Verify 3 is returned
  EXPECT_EQ(3, val);

  // Verify result set has no more data beyond row 3
  ASSERT_EQ(SQL_NO_DATA, SQLFetch(this->stmt));

#ifdef __APPLE__
  // With iODBC we expect SQL_SUCCESS and the buffer unchanged in this situation.
  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 1, SQL_C_LONG, &val, 0, nullptr));
  EXPECT_EQ(3, val);
#else
  ASSERT_EQ(SQL_ERROR, SQLGetData(this->stmt, 1, SQL_C_LONG, &val, 0, &ind));
  // Invalid cursor state
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorState24000);
#endif
}

TYPED_TEST(StatementTest, TestSQLFetchScrollRowFetching) {
  SQLLEN rows_fetched;
  SQLSetStmtAttr(this->stmt, SQL_ATTR_ROWS_FETCHED_PTR, &rows_fetched, 0);

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql,
                              LR"(
   SELECT 1 AS small_table
   UNION ALL
   SELECT 2
   UNION ALL
   SELECT 3;
 )");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  // Fetch row 1
  ASSERT_EQ(SQL_SUCCESS, SQLFetchScroll(this->stmt, SQL_FETCH_NEXT, 0));

  SQLINTEGER val;
  SQLLEN buf_len = sizeof(val);
  SQLLEN ind;

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 1, SQL_C_LONG, &val, buf_len, &ind));
  // Verify 1 is returned
  EXPECT_EQ(1, val);
  // Verify 1 row is fetched
  EXPECT_EQ(1, rows_fetched);

  // Fetch row 2
  ASSERT_EQ(SQL_SUCCESS, SQLFetchScroll(this->stmt, SQL_FETCH_NEXT, 0));

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 1, SQL_C_LONG, &val, buf_len, &ind));

  // Verify 2 is returned
  EXPECT_EQ(2, val);
  // Verify 1 row is fetched in the last SQLFetchScroll call
  EXPECT_EQ(1, rows_fetched);

  // Fetch row 3
  ASSERT_EQ(SQL_SUCCESS, SQLFetchScroll(this->stmt, SQL_FETCH_NEXT, 0));

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 1, SQL_C_LONG, &val, buf_len, &ind));

  // Verify 3 is returned
  EXPECT_EQ(3, val);
  // Verify 1 row is fetched in the last SQLFetchScroll call
  EXPECT_EQ(1, rows_fetched);

  // Verify result set has no more data beyond row 3
  ASSERT_EQ(SQL_NO_DATA, SQLFetchScroll(this->stmt, SQL_FETCH_NEXT, 0));

#ifdef __APPLE__
  // With iODBC we expect SQL_SUCCESS and the buffer unchanged in this situation.
  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 1, SQL_C_LONG, &val, 0, nullptr));
  EXPECT_EQ(3, val);
#else
  ASSERT_EQ(SQL_ERROR, SQLGetData(this->stmt, 1, SQL_C_LONG, &val, 0, &ind));
  // Invalid cursor state
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorState24000);
#endif
}

TYPED_TEST(StatementTest, TestSQLFetchScrollUnsupportedOrientation) {
  // SQL_FETCH_NEXT is the only supported fetch orientation.

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT 1;");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_ERROR, SQLFetchScroll(this->stmt, SQL_FETCH_PRIOR, 0));

  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateHYC00);

  SQLLEN fetch_offset = 1;
  ASSERT_EQ(SQL_ERROR, SQLFetchScroll(this->stmt, SQL_FETCH_RELATIVE, fetch_offset));

  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateHYC00);

  ASSERT_EQ(SQL_ERROR, SQLFetchScroll(this->stmt, SQL_FETCH_ABSOLUTE, fetch_offset));

  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateHYC00);

  ASSERT_EQ(SQL_ERROR, SQLFetchScroll(this->stmt, SQL_FETCH_FIRST, 0));

  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateHYC00);

  ASSERT_EQ(SQL_ERROR, SQLFetchScroll(this->stmt, SQL_FETCH_LAST, 0));

  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateHYC00);

  ASSERT_EQ(SQL_ERROR, SQLFetchScroll(this->stmt, SQL_FETCH_BOOKMARK, fetch_offset));

#ifdef __APPLE__
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateHYC00);
#else
  // Windows DM returns state HY106 for SQL_FETCH_BOOKMARK
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateHY106);
#endif  // __APPLE__
}

TYPED_TEST(StatementTest, TestSQLExecDirectVarcharTruncation) {
  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT 'VERY LONG STRING here' AS string_col;");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  const int len = 17;
  SQLCHAR char_val[len];
  SQLLEN buf_len = sizeof(SQLCHAR) * len;
  SQLLEN ind;
  ASSERT_EQ(SQL_SUCCESS_WITH_INFO,
            SQLGetData(this->stmt, 1, SQL_C_CHAR, &char_val, buf_len, &ind));
  // Verify string truncation is reported
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorState01004);

  EXPECT_EQ(std::string("VERY LONG STRING"), ODBC::SqlStringToString(char_val));
  EXPECT_EQ(21, ind);

  // Fetch same column 2nd time
  const int len2 = 2;
  SQLCHAR char_val2[len2];
  buf_len = sizeof(SQLCHAR) * len2;
  ASSERT_EQ(SQL_SUCCESS_WITH_INFO,
            SQLGetData(this->stmt, 1, SQL_C_CHAR, &char_val2, buf_len, &ind));
  // Verify string truncation is reported
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorState01004);

  EXPECT_EQ(std::string(" "), ODBC::SqlStringToString(char_val2));
  EXPECT_EQ(5, ind);

  // Fetch same column 3rd time
  const int len3 = 5;
  SQLCHAR char_val3[len3];
  buf_len = sizeof(SQLCHAR) * len3;

  // Verify that there is no more truncation reports. The full string has been fetched.
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 1, SQL_C_CHAR, &char_val3, buf_len, &ind));

  EXPECT_EQ(std::string("here"), ODBC::SqlStringToString(char_val3));
  EXPECT_EQ(4, ind);

  // Attempt to fetch data 4th time
  SQLCHAR char_val4[len];
  // Verify SQL_NO_DATA is returned
  ASSERT_EQ(SQL_NO_DATA, SQLGetData(this->stmt, 1, SQL_C_CHAR, &char_val4, 0, &ind));
}

TYPED_TEST(StatementTest, TestSQLExecDirectWVarcharTruncation) {
  ASSIGN_SQLWCHAR_ARR_AND_LEN(
      wsql, L"SELECT 'VERY LONG Unicode STRING 句子 here' AS wstring_col;");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  const int len = 28;
  SQLWCHAR wchar_val[len];
  size_t wchar_size = GetSqlWCharSize();
  SQLLEN buf_len = wchar_size * len;
  SQLLEN ind;
  ASSERT_EQ(SQL_SUCCESS_WITH_INFO,
            SQLGetData(this->stmt, 1, SQL_C_WCHAR, &wchar_val, buf_len, &ind));
  // Verify string truncation is reported
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorState01004);

  std::wstring wchar_result = ConvertToWString(wchar_val);
  EXPECT_EQ(std::wstring(L"VERY LONG Unicode STRING 句子"), wchar_result);
  EXPECT_EQ(32 * wchar_size, ind);

  // Fetch same column 2nd time
  const int len2 = 2;
  SQLWCHAR wchar_val2[len2];
  buf_len = wchar_size * len2;
  ASSERT_EQ(SQL_SUCCESS_WITH_INFO,
            SQLGetData(this->stmt, 1, SQL_C_WCHAR, &wchar_val2, buf_len, &ind));
  // Verify string truncation is reported
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorState01004);

  wchar_result = ConvertToWString(wchar_val2);
  EXPECT_EQ(std::wstring(L" "), wchar_result);
  EXPECT_EQ(5 * wchar_size, ind);

  // Fetch same column 3rd time
  const int len3 = 5;
  SQLWCHAR wchar_val3[len3];
  buf_len = wchar_size * len3;

  // Verify that there is no more truncation reports. The full string has been fetched.
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 1, SQL_C_WCHAR, &wchar_val3, buf_len, &ind));

  wchar_result = ConvertToWString(wchar_val3);
  EXPECT_EQ(std::wstring(L"here"), wchar_result);
  EXPECT_EQ(4 * wchar_size, ind);

  // Attempt to fetch data 4th time
  SQLWCHAR wchar_val4[len];
  // Verify SQL_NO_DATA is returned
  ASSERT_EQ(SQL_NO_DATA, SQLGetData(this->stmt, 1, SQL_C_WCHAR, &wchar_val4, 0, &ind));
}

TEST_F(StatementMockTest, TestSQLExecDirectVarbinaryTruncation) {
  // Have binary test on mock test base as remote test servers tend to have different
  // formats for binary data

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT X'ABCDEFAB' AS c_varbinary;");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  // varbinary
  std::vector<int8_t> varbinary_val(3);
  SQLLEN buf_len = varbinary_val.size();
  SQLLEN ind;
  ASSERT_EQ(SQL_SUCCESS_WITH_INFO,
            SQLGetData(this->stmt, 1, SQL_C_BINARY, &varbinary_val[0], buf_len, &ind));
  // Verify binary truncation is reported
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorState01004);
  EXPECT_EQ(static_cast<char>('\xAB'), static_cast<char>(varbinary_val[0]));
  EXPECT_EQ(static_cast<char>('\xCD'), static_cast<char>(varbinary_val[1]));
  EXPECT_EQ(static_cast<char>('\xEF'), static_cast<char>(varbinary_val[2]));
  EXPECT_EQ(4, ind);

  // Fetch same column 2nd time
  std::vector<int8_t> varbinary_val2(1);
  buf_len = varbinary_val2.size();

  // Verify that there is no more truncation reports. The full binary has been fetched.
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 1, SQL_C_BINARY, &varbinary_val2[0], buf_len, &ind));

  EXPECT_EQ(static_cast<char>('\xAB'), static_cast<char>(varbinary_val2[0]));
  EXPECT_EQ(1, ind);

  // Attempt to fetch data 3rd time
  std::vector<int8_t> varbinary_val3(1);
  buf_len = varbinary_val3.size();
  // Verify SQL_NO_DATA is returned
  ASSERT_EQ(SQL_NO_DATA,
            SQLGetData(this->stmt, 1, SQL_C_BINARY, &varbinary_val3[0], buf_len, &ind));
}

TYPED_TEST(StatementTest, DISABLED_TestSQLExecDirectFloatTruncation) {
  // Test is disabled until float truncation is supported.
  // GH-46985: return warning message instead of error on float truncation case
  std::wstring wsql;
  if constexpr (std::is_same_v<TypeParam, StatementMockTest>) {
    wsql = L"SELECT CAST(1.234 AS REAL) AS float_val";
  } else if constexpr (std::is_same_v<TypeParam, StatementRemoteTest>) {
    wsql = L"SELECT CAST(1.234 AS FLOAT) AS float_val";
  }
  std::vector<SQLWCHAR> sql0(wsql.begin(), wsql.end());

  ASSERT_EQ(SQL_SUCCESS,
            SQLExecDirect(this->stmt, &sql0[0], static_cast<SQLINTEGER>(sql0.size())));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  int16_t ssmall_int_val;

  ASSERT_EQ(SQL_SUCCESS_WITH_INFO,
            SQLGetData(this->stmt, 1, SQL_C_SSHORT, &ssmall_int_val, 0, nullptr));
  // Verify float truncation is reported
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorState01S07);

  EXPECT_EQ(1, ssmall_int_val);
}

TEST_F(StatementRemoteTest, TestSQLExecDirectNullQuery) {
  // Limitation on mock test server prevents null from working properly, so use remote
  // server instead. Mock server has type `DENSE_UNION` for null column data.

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT null as null_col;");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  SQLINTEGER val;
  SQLLEN ind;

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 1, SQL_C_LONG, &val, 0, &ind));

  // Verify SQL_NULL_DATA is returned for indicator
  EXPECT_EQ(SQL_NULL_DATA, ind);
}

TEST_F(StatementMockTest, TestSQLExecDirectTruncationQueryNullIndicator) {
  // Driver should not error out when indicator is null if the cell is non-null
  // Have binary test on mock test base as remote test servers tend to have different
  // formats for binary data

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql,
                              LR"(
       SELECT 1,
       'VERY LONG STRING here' AS string_col,
       'VERY LONG Unicode STRING 句子 here' AS wstring_col,
       X'ABCDEFAB' AS c_varbinary;
 )");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  SQLINTEGER val;
  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 1, SQL_C_LONG, &val, 0, nullptr));
  // Verify 1 is returned for non-truncation case.
  EXPECT_EQ(1, val);

  // Char
  const int len = 17;
  SQLCHAR char_val[len];
  SQLLEN buf_len = sizeof(SQLCHAR) * len;
  ASSERT_EQ(SQL_SUCCESS_WITH_INFO,
            SQLGetData(this->stmt, 2, SQL_C_CHAR, &char_val, buf_len, nullptr));
  // Verify string truncation is reported
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorState01004);

  // WChar
  const int len2 = 28;
  SQLWCHAR wchar_val[len2];
  size_t wchar_size = GetSqlWCharSize();
  buf_len = wchar_size * len2;
  ASSERT_EQ(SQL_SUCCESS_WITH_INFO,
            SQLGetData(this->stmt, 3, SQL_C_WCHAR, &wchar_val, buf_len, nullptr));
  // Verify string truncation is reported
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorState01004);

  // varbinary
  std::vector<int8_t> varbinary_val(3);
  buf_len = varbinary_val.size();
  ASSERT_EQ(SQL_SUCCESS_WITH_INFO,
            SQLGetData(this->stmt, 4, SQL_C_BINARY, &varbinary_val[0], buf_len, nullptr));
  // Verify binary truncation is reported
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorState01004);
}

TEST_F(StatementRemoteTest, TestSQLExecDirectNullQueryNullIndicator) {
  // Limitation on mock test server prevents null from working properly, so use remote
  // server instead. Mock server has type `DENSE_UNION` for null column data.

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT null as null_col;");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  SQLINTEGER val;

  ASSERT_EQ(SQL_ERROR, SQLGetData(this->stmt, 1, SQL_C_LONG, &val, 0, nullptr));
  // Verify invalid null indicator is reported, as it is required
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorState22002);
}

// The MacOS and Linux Driver Managers return SQL_ERROR when invalid buffer length is
// provided to SQLGetData
#ifdef _WIN32
TYPED_TEST(StatementTest, TestSQLExecDirectIgnoreInvalidBufLen) {
  // Verify the driver ignores invalid buffer length for fixed data types

  std::wstring wsql = this->GetQueryAllDataTypes();
  std::vector<SQLWCHAR> sql0(wsql.begin(), wsql.end());

  ASSERT_EQ(SQL_SUCCESS,
            SQLExecDirect(this->stmt, &sql0[0], static_cast<SQLINTEGER>(sql0.size())));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  // Numeric Types

  // Signed Tiny Int
  int8_t stiny_int_val;
  SQLLEN invalid_buf_len = -1;
  SQLLEN ind;

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 1, SQL_C_STINYINT, &stiny_int_val,
                                    invalid_buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<int8_t>::min(), stiny_int_val);

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 2, SQL_C_STINYINT, &stiny_int_val,
                                    invalid_buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<int8_t>::max(), stiny_int_val);

  // Unsigned Tiny Int
  uint8_t utiny_int_val;
  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 3, SQL_C_UTINYINT, &utiny_int_val,
                                    invalid_buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<uint8_t>::min(), utiny_int_val);

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 4, SQL_C_UTINYINT, &utiny_int_val,
                                    invalid_buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<uint8_t>::max(), utiny_int_val);

  // Signed Small Int
  int16_t ssmall_int_val;
  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 5, SQL_C_SSHORT, &ssmall_int_val,
                                    invalid_buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<int16_t>::min(), ssmall_int_val);

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 6, SQL_C_SSHORT, &ssmall_int_val,
                                    invalid_buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<int16_t>::max(), ssmall_int_val);

  // Unsigned Small Int
  uint16_t usmall_int_val;
  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 7, SQL_C_USHORT, &usmall_int_val,
                                    invalid_buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<uint16_t>::min(), usmall_int_val);

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 8, SQL_C_USHORT, &usmall_int_val,
                                    invalid_buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<uint16_t>::max(), usmall_int_val);

  // Signed Integer
  SQLINTEGER slong_val;
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 9, SQL_C_SLONG, &slong_val, invalid_buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLINTEGER>::min(), slong_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 10, SQL_C_SLONG, &slong_val, invalid_buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLINTEGER>::max(), slong_val);

  // Unsigned Integer
  SQLUINTEGER ulong_val;
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 11, SQL_C_ULONG, &ulong_val, invalid_buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLUINTEGER>::min(), ulong_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 12, SQL_C_ULONG, &ulong_val, invalid_buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLUINTEGER>::max(), ulong_val);

  // Signed Big Int
  SQLBIGINT sbig_int_val;
  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 13, SQL_C_SBIGINT, &sbig_int_val,
                                    invalid_buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLBIGINT>::min(), sbig_int_val);

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 14, SQL_C_SBIGINT, &sbig_int_val,
                                    invalid_buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLBIGINT>::max(), sbig_int_val);

  // Unsigned Big Int
  SQLUBIGINT ubig_int_val;

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 15, SQL_C_UBIGINT, &ubig_int_val,
                                    invalid_buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLUBIGINT>::min(), ubig_int_val);

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 16, SQL_C_UBIGINT, &ubig_int_val,
                                    invalid_buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLUBIGINT>::max(), ubig_int_val);

  // Decimal
  SQL_NUMERIC_STRUCT decimal_val;
  memset(&decimal_val, 0, sizeof(decimal_val));

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 17, SQL_C_NUMERIC, &decimal_val,
                                    invalid_buf_len, &ind));
  // Check for negative decimal_val value
  EXPECT_EQ(0, decimal_val.sign);
  EXPECT_EQ(0, decimal_val.scale);
  EXPECT_EQ(38, decimal_val.precision);
  EXPECT_THAT(decimal_val.val, ::testing::ElementsAre(0xFF, 0xC9, 0x9A, 0x3B, 0, 0, 0, 0,
                                                      0, 0, 0, 0, 0, 0, 0, 0));

  memset(&decimal_val, 0, sizeof(decimal_val));

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 18, SQL_C_NUMERIC, &decimal_val,
                                    invalid_buf_len, &ind));
  // Check for positive decimal_val value
  EXPECT_EQ(1, decimal_val.sign);
  EXPECT_EQ(0, decimal_val.scale);
  EXPECT_EQ(38, decimal_val.precision);
  EXPECT_THAT(decimal_val.val, ::testing::ElementsAre(0xFF, 0xC9, 0x9A, 0x3B, 0, 0, 0, 0,
                                                      0, 0, 0, 0, 0, 0, 0, 0));

  // Float
  float float_val;

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 19, SQL_C_FLOAT, &float_val, invalid_buf_len, &ind));
  // Get minimum negative float value
  EXPECT_EQ(-std::numeric_limits<float>::max(), float_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 20, SQL_C_FLOAT, &float_val, invalid_buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<float>::max(), float_val);

  // Double
  SQLDOUBLE double_val;
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 21, SQL_C_DOUBLE, &double_val, invalid_buf_len, &ind));
  // Get minimum negative double value
  EXPECT_EQ(-std::numeric_limits<SQLDOUBLE>::max(), double_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 22, SQL_C_DOUBLE, &double_val, invalid_buf_len, &ind));
  EXPECT_EQ(std::numeric_limits<SQLDOUBLE>::max(), double_val);

  // Bit
  bool bit_val;
  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 23, SQL_C_BIT, &bit_val, invalid_buf_len, &ind));
  EXPECT_EQ(false, bit_val);

  ASSERT_EQ(SQL_SUCCESS,
            SQLGetData(this->stmt, 24, SQL_C_BIT, &bit_val, invalid_buf_len, &ind));
  EXPECT_EQ(true, bit_val);

  // Date and Timestamp

  // Date
  SQL_DATE_STRUCT date_var{};
  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 29, SQL_C_TYPE_DATE, &date_var,
                                    invalid_buf_len, &ind));
  // Check min values for date. Min valid year is 1400.
  EXPECT_EQ(1, date_var.day);
  EXPECT_EQ(1, date_var.month);
  EXPECT_EQ(1400, date_var.year);

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 30, SQL_C_TYPE_DATE, &date_var,
                                    invalid_buf_len, &ind));
  // Check max values for date. Max valid year is 9999.
  EXPECT_EQ(31, date_var.day);
  EXPECT_EQ(12, date_var.month);
  EXPECT_EQ(9999, date_var.year);

  // Timestamp
  SQL_TIMESTAMP_STRUCT timestamp_var{};

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 31, SQL_C_TYPE_TIMESTAMP, &timestamp_var,
                                    invalid_buf_len, &ind));
  // Check min values for date. Min valid year is 1400.
  EXPECT_EQ(1, timestamp_var.day);
  EXPECT_EQ(1, timestamp_var.month);
  EXPECT_EQ(1400, timestamp_var.year);
  EXPECT_EQ(0, timestamp_var.hour);
  EXPECT_EQ(0, timestamp_var.minute);
  EXPECT_EQ(0, timestamp_var.second);
  EXPECT_EQ(0, timestamp_var.fraction);

  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 32, SQL_C_TYPE_TIMESTAMP, &timestamp_var,
                                    invalid_buf_len, &ind));
  // Check max values for date. Max valid year is 9999.
  EXPECT_EQ(31, timestamp_var.day);
  EXPECT_EQ(12, timestamp_var.month);
  EXPECT_EQ(9999, timestamp_var.year);
  EXPECT_EQ(23, timestamp_var.hour);
  EXPECT_EQ(59, timestamp_var.minute);
  EXPECT_EQ(59, timestamp_var.second);
  EXPECT_EQ(0, timestamp_var.fraction);
}
#endif  // _WIN32

TYPED_TEST(StatementTest, TestSQLBindColDataQuery) {
  // Numeric Types

  // Signed Tiny Int
  int8_t stiny_int_val_min;
  int8_t stiny_int_val_max;
  SQLLEN buf_len = 0;
  SQLLEN ind;

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 1, SQL_C_STINYINT, &stiny_int_val_min, buf_len, &ind));

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 2, SQL_C_STINYINT, &stiny_int_val_max, buf_len, &ind));

  // Unsigned Tiny Int
  uint8_t utiny_int_val_min;
  uint8_t utiny_int_val_max;

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 3, SQL_C_UTINYINT, &utiny_int_val_min, buf_len, &ind));

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 4, SQL_C_UTINYINT, &utiny_int_val_max, buf_len, &ind));

  // Signed Small Int
  int16_t ssmall_int_val_min;
  int16_t ssmall_int_val_max;

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 5, SQL_C_SSHORT, &ssmall_int_val_min, buf_len, &ind));

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 6, SQL_C_SSHORT, &ssmall_int_val_max, buf_len, &ind));

  // Unsigned Small Int
  uint16_t usmall_int_val_min;
  uint16_t usmall_int_val_max;

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 7, SQL_C_USHORT, &usmall_int_val_min, buf_len, &ind));

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 8, SQL_C_USHORT, &usmall_int_val_max, buf_len, &ind));

  // Signed Integer
  SQLINTEGER slong_val_min;
  SQLINTEGER slong_val_max;

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 9, SQL_C_SLONG, &slong_val_min, buf_len, &ind));

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 10, SQL_C_SLONG, &slong_val_max, buf_len, &ind));

  // Unsigned Integer
  SQLUINTEGER ulong_val_min;
  SQLUINTEGER ulong_val_max;

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 11, SQL_C_ULONG, &ulong_val_min, buf_len, &ind));

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 12, SQL_C_ULONG, &ulong_val_max, buf_len, &ind));

  // Signed Big Int
  SQLBIGINT sbig_int_val_min;
  SQLBIGINT sbig_int_val_max;

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 13, SQL_C_SBIGINT, &sbig_int_val_min, buf_len, &ind));

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 14, SQL_C_SBIGINT, &sbig_int_val_max, buf_len, &ind));

  // Unsigned Big Int
  SQLUBIGINT ubig_int_val_min;
  SQLUBIGINT ubig_int_val_max;

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 15, SQL_C_UBIGINT, &ubig_int_val_min, buf_len, &ind));

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 16, SQL_C_UBIGINT, &ubig_int_val_max, buf_len, &ind));

  // Decimal
  SQL_NUMERIC_STRUCT decimal_val_neg;
  SQL_NUMERIC_STRUCT decimal_val_pos;
  memset(&decimal_val_neg, 0, sizeof(decimal_val_neg));
  memset(&decimal_val_pos, 0, sizeof(decimal_val_pos));

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 17, SQL_C_NUMERIC, &decimal_val_neg, buf_len, &ind));

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 18, SQL_C_NUMERIC, &decimal_val_pos, buf_len, &ind));

  // Float
  float float_val_min;
  float float_val_max;

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 19, SQL_C_FLOAT, &float_val_min, buf_len, &ind));

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 20, SQL_C_FLOAT, &float_val_max, buf_len, &ind));

  // Double
  SQLDOUBLE double_val_min;
  SQLDOUBLE double_val_max;

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 21, SQL_C_DOUBLE, &double_val_min, buf_len, &ind));

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 22, SQL_C_DOUBLE, &double_val_max, buf_len, &ind));

  // Bit
  bool bit_val_false;
  bool bit_val_true;

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 23, SQL_C_BIT, &bit_val_false, buf_len, &ind));

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 24, SQL_C_BIT, &bit_val_true, buf_len, &ind));

  // Characters
  SQLCHAR char_val[2];
  buf_len = sizeof(SQLCHAR) * 2;

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 25, SQL_C_CHAR, &char_val, buf_len, &ind));

  SQLWCHAR wchar_val[2];
  size_t wchar_size = GetSqlWCharSize();
  buf_len = wchar_size * 2;

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 26, SQL_C_WCHAR, &wchar_val, buf_len, &ind));

  SQLWCHAR wvarchar_val[3];
  buf_len = wchar_size * 3;

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 27, SQL_C_WCHAR, &wvarchar_val, buf_len, &ind));

  SQLCHAR varchar_val[4];
  buf_len = sizeof(SQLCHAR) * 4;

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 28, SQL_C_CHAR, &varchar_val, buf_len, &ind));

  // Date and Timestamp
  SQL_DATE_STRUCT date_val_min{}, date_val_max{};
  buf_len = 0;

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 29, SQL_C_TYPE_DATE, &date_val_min, buf_len, &ind));

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 30, SQL_C_TYPE_DATE, &date_val_max, buf_len, &ind));

  SQL_TIMESTAMP_STRUCT timestamp_val_min{}, timestamp_val_max{};

  ASSERT_EQ(SQL_SUCCESS, SQLBindCol(this->stmt, 31, SQL_C_TYPE_TIMESTAMP,
                                    &timestamp_val_min, buf_len, &ind));

  ASSERT_EQ(SQL_SUCCESS, SQLBindCol(this->stmt, 32, SQL_C_TYPE_TIMESTAMP,
                                    &timestamp_val_max, buf_len, &ind));

  // Execute query and fetch data once since there is only 1 row.
  std::wstring wsql = this->GetQueryAllDataTypes();
  std::vector<SQLWCHAR> sql0(wsql.begin(), wsql.end());

  ASSERT_EQ(SQL_SUCCESS,
            SQLExecDirect(this->stmt, &sql0[0], static_cast<SQLINTEGER>(sql0.size())));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  // Data verification

  // Signed Tiny Int
  EXPECT_EQ(std::numeric_limits<int8_t>::min(), stiny_int_val_min);
  EXPECT_EQ(std::numeric_limits<int8_t>::max(), stiny_int_val_max);

  // Unsigned Tiny Int
  EXPECT_EQ(std::numeric_limits<uint8_t>::min(), utiny_int_val_min);
  EXPECT_EQ(std::numeric_limits<uint8_t>::max(), utiny_int_val_max);

  // Signed Small Int
  EXPECT_EQ(std::numeric_limits<int16_t>::min(), ssmall_int_val_min);
  EXPECT_EQ(std::numeric_limits<int16_t>::max(), ssmall_int_val_max);

  // Unsigned Small Int
  EXPECT_EQ(std::numeric_limits<uint16_t>::min(), usmall_int_val_min);
  EXPECT_EQ(std::numeric_limits<uint16_t>::max(), usmall_int_val_max);

  // Signed Long
  EXPECT_EQ(std::numeric_limits<SQLINTEGER>::min(), slong_val_min);
  EXPECT_EQ(std::numeric_limits<SQLINTEGER>::max(), slong_val_max);

  // Unsigned Long
  EXPECT_EQ(std::numeric_limits<SQLUINTEGER>::min(), ulong_val_min);
  EXPECT_EQ(std::numeric_limits<SQLUINTEGER>::max(), ulong_val_max);

  // Signed Big Int
  EXPECT_EQ(std::numeric_limits<SQLBIGINT>::min(), sbig_int_val_min);
  EXPECT_EQ(std::numeric_limits<SQLBIGINT>::max(), sbig_int_val_max);

  // Unsigned Big Int
  EXPECT_EQ(std::numeric_limits<SQLUBIGINT>::min(), ubig_int_val_min);
  EXPECT_EQ(std::numeric_limits<SQLUBIGINT>::max(), ubig_int_val_max);

  // Decimal
  EXPECT_EQ(0, decimal_val_neg.sign);
  EXPECT_EQ(0, decimal_val_neg.scale);
  EXPECT_EQ(38, decimal_val_neg.precision);
  EXPECT_THAT(decimal_val_neg.val, ::testing::ElementsAre(0xFF, 0xC9, 0x9A, 0x3B, 0, 0, 0,
                                                          0, 0, 0, 0, 0, 0, 0, 0, 0));

  EXPECT_EQ(1, decimal_val_pos.sign);
  EXPECT_EQ(0, decimal_val_pos.scale);
  EXPECT_EQ(38, decimal_val_pos.precision);
  EXPECT_THAT(decimal_val_pos.val, ::testing::ElementsAre(0xFF, 0xC9, 0x9A, 0x3B, 0, 0, 0,
                                                          0, 0, 0, 0, 0, 0, 0, 0, 0));

  // Float
  EXPECT_EQ(-std::numeric_limits<float>::max(), float_val_min);
  EXPECT_EQ(std::numeric_limits<float>::max(), float_val_max);

  // Double
  EXPECT_EQ(-std::numeric_limits<SQLDOUBLE>::max(), double_val_min);
  EXPECT_EQ(std::numeric_limits<SQLDOUBLE>::max(), double_val_max);

  // Bit
  EXPECT_EQ(false, bit_val_false);
  EXPECT_EQ(true, bit_val_true);

  // Characters
  EXPECT_EQ('Z', char_val[0]);
  EXPECT_EQ(L'你', wchar_val[0]);
  EXPECT_EQ(L'你', wvarchar_val[0]);
  EXPECT_EQ(L'好', wvarchar_val[1]);

  EXPECT_EQ('X', varchar_val[0]);
  EXPECT_EQ('Y', varchar_val[1]);
  EXPECT_EQ('Z', varchar_val[2]);

  // Date
  EXPECT_EQ(1, date_val_min.day);
  EXPECT_EQ(1, date_val_min.month);
  EXPECT_EQ(1400, date_val_min.year);

  EXPECT_EQ(31, date_val_max.day);
  EXPECT_EQ(12, date_val_max.month);
  EXPECT_EQ(9999, date_val_max.year);

  // Timestamp
  EXPECT_EQ(1, timestamp_val_min.day);
  EXPECT_EQ(1, timestamp_val_min.month);
  EXPECT_EQ(1400, timestamp_val_min.year);
  EXPECT_EQ(0, timestamp_val_min.hour);
  EXPECT_EQ(0, timestamp_val_min.minute);
  EXPECT_EQ(0, timestamp_val_min.second);
  EXPECT_EQ(0, timestamp_val_min.fraction);

  EXPECT_EQ(31, timestamp_val_max.day);
  EXPECT_EQ(12, timestamp_val_max.month);
  EXPECT_EQ(9999, timestamp_val_max.year);
  EXPECT_EQ(23, timestamp_val_max.hour);
  EXPECT_EQ(59, timestamp_val_max.minute);
  EXPECT_EQ(59, timestamp_val_max.second);
  EXPECT_EQ(0, timestamp_val_max.fraction);
}

TEST_F(StatementRemoteTest, TestSQLBindColTimeQuery) {
  // Mock server test is skipped due to limitation on the mock server.
  // Time type from mock server does not include the fraction

  SQL_TIME_STRUCT time_var_min{};
  SQL_TIME_STRUCT time_var_max{};
  SQLLEN buf_len = sizeof(time_var_min);
  SQLLEN ind;

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 1, SQL_C_TYPE_TIME, &time_var_min, buf_len, &ind));

  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 2, SQL_C_TYPE_TIME, &time_var_max, buf_len, &ind));

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql,
                              LR"(
   SELECT CAST(TIME '00:00:00' AS TIME) AS time_min,
          CAST(TIME '23:59:59' AS TIME) AS time_max;
   )");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  // Check min values for time.
  EXPECT_EQ(0, time_var_min.hour);
  EXPECT_EQ(0, time_var_min.minute);
  EXPECT_EQ(0, time_var_min.second);

  // Check max values for time.
  EXPECT_EQ(23, time_var_max.hour);
  EXPECT_EQ(59, time_var_max.minute);
  EXPECT_EQ(59, time_var_max.second);
}

TEST_F(StatementMockTest, TestSQLBindColVarbinaryQuery) {
  // Have binary test on mock test base as remote test servers tend to have different
  // formats for binary data

  // varbinary
  std::vector<int8_t> varbinary_val(3);
  SQLLEN buf_len = varbinary_val.size();
  SQLLEN ind;
  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 1, SQL_C_BINARY, &varbinary_val[0], buf_len, &ind));

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT X'ABCDEF' AS c_varbinary;");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  // Check varbinary values
  EXPECT_EQ(static_cast<char>('\xAB'), static_cast<char>(varbinary_val[0]));
  EXPECT_EQ(static_cast<char>('\xCD'), static_cast<char>(varbinary_val[1]));
  EXPECT_EQ(static_cast<char>('\xEF'), static_cast<char>(varbinary_val[2]));
}

TEST_F(StatementRemoteTest, TestSQLBindColNullQuery) {
  // Limitation on mock test server prevents null from working properly, so use remote
  // server instead. Mock server has type `DENSE_UNION` for null column data.

  SQLINTEGER val;
  SQLLEN ind;

  ASSERT_EQ(SQL_SUCCESS, SQLBindCol(this->stmt, 1, SQL_C_LONG, &val, 0, &ind));

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT null as null_col;");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  // Verify SQL_NULL_DATA is returned for indicator
  EXPECT_EQ(SQL_NULL_DATA, ind);
}

TEST_F(StatementRemoteTest, TestSQLBindColNullQueryNullIndicator) {
  // Limitation on mock test server prevents null from working properly, so use remote
  // server instead. Mock server has type `DENSE_UNION` for null column data.

  SQLINTEGER val;

  ASSERT_EQ(SQL_SUCCESS, SQLBindCol(this->stmt, 1, SQL_C_LONG, &val, 0, 0));

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT null as null_col;");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_ERROR, SQLFetch(this->stmt));
  // Verify invalid null indicator is reported, as it is required
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorState22002);
}

TYPED_TEST(StatementTest, TestSQLBindColRowFetching) {
  SQLINTEGER val;
  SQLLEN buf_len = sizeof(val);
  SQLLEN ind;

  // Same variable will be used for column 1, the value of `val`
  // should be updated after every SQLFetch call.
  ASSERT_EQ(SQL_SUCCESS, SQLBindCol(this->stmt, 1, SQL_C_LONG, &val, buf_len, &ind));

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql,
                              LR"(
   SELECT 1 AS small_table
   UNION ALL
   SELECT 2
   UNION ALL
   SELECT 3;
 )");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  // Fetch row 1
  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  // Verify 1 is returned
  EXPECT_EQ(1, val);

  // Fetch row 2
  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  // Verify 2 is returned
  EXPECT_EQ(2, val);

  // Fetch row 3
  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  // Verify 3 is returned
  EXPECT_EQ(3, val);

  // Verify result set has no more data beyond row 3
  ASSERT_EQ(SQL_NO_DATA, SQLFetch(this->stmt));
}

TYPED_TEST(StatementTest, TestChangingAppRowDescriptorRebindsColumns) {
  SQLINTEGER implicit_value = -1;
  SQLLEN implicit_indicator;
  ASSERT_EQ(SQL_SUCCESS, SQLBindCol(this->stmt, 1, SQL_C_LONG, &implicit_value,
                                    sizeof(implicit_value), &implicit_indicator));

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql,
                              LR"(
   SELECT 1 AS val
   UNION ALL SELECT 2
   UNION ALL SELECT 3;
 )");
  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));
  EXPECT_EQ(1, implicit_value);

  SQLHDESC explicit_ard;
  ASSERT_EQ(SQL_SUCCESS, SQLAllocHandle(SQL_HANDLE_DESC, this->conn, &explicit_ard));
  ASSERT_EQ(SQL_SUCCESS,
            SQLSetStmtAttr(this->stmt, SQL_ATTR_APP_ROW_DESC, explicit_ard, 0));
  SQLINTEGER explicit_value = -1;
  SQLLEN explicit_indicator;
  ASSERT_EQ(SQL_SUCCESS, SQLBindCol(this->stmt, 1, SQL_C_LONG, &explicit_value,
                                    sizeof(explicit_value), &explicit_indicator));
  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));
  EXPECT_EQ(2, explicit_value);

  // Releasing an active explicit ARD restores and rebinds the implicit ARD.
  ASSERT_EQ(SQL_SUCCESS, SQLFreeHandle(SQL_HANDLE_DESC, explicit_ard));
  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));
  EXPECT_EQ(3, implicit_value);
  EXPECT_EQ(2, explicit_value);
}

TYPED_TEST(StatementTest, TestSQLBindColRowArraySize) {
  // Set SQL_ATTR_ROW_ARRAY_SIZE to fetch 3 rows at once

  constexpr SQLULEN rows = 3;
  SQLINTEGER val[rows];
  SQLLEN buf_len = sizeof(val);
  SQLLEN ind[rows];

  // Same variable will be used for column 1, the value of `val`
  // should be updated after every SQLFetch call.
  ASSERT_EQ(SQL_SUCCESS, SQLBindCol(this->stmt, 1, SQL_C_LONG, val, buf_len, ind));

  SQLLEN rows_fetched;
  ASSERT_EQ(SQL_SUCCESS,
            SQLSetStmtAttr(this->stmt, SQL_ATTR_ROWS_FETCHED_PTR, &rows_fetched, 0));

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql,
                              LR"(
   SELECT 1 AS small_table
   UNION ALL
   SELECT 2
   UNION ALL
   SELECT 3;
 )");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLSetStmtAttr(this->stmt, SQL_ATTR_ROW_ARRAY_SIZE,
                                        reinterpret_cast<SQLPOINTER>(rows), 0));

  // Fetch 3 rows at once
  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  // Verify 3 rows are fetched
  EXPECT_EQ(3, rows_fetched);

  // Verify 1 is returned
  EXPECT_EQ(1, val[0]);
  // Verify 2 is returned
  EXPECT_EQ(2, val[1]);
  // Verify 3 is returned
  EXPECT_EQ(3, val[2]);

  // Verify result set has no more data beyond row 3
  ASSERT_EQ(SQL_NO_DATA, SQLFetch(this->stmt));
}

TYPED_TEST(StatementTest, DISABLED_TestSQLBindColIndicatorOnly) {
  // GH-47021 TODO: implement driver to return indicator value when data pointer is null

  // Verify driver supports null data pointer with valid indicator pointer

  // Numeric Types

  // Signed Tiny Int
  SQLLEN stiny_int_ind;
  EXPECT_EQ(SQL_SUCCESS, SQLBindCol(this->stmt, 1, SQL_C_STINYINT, 0, 0, &stiny_int_ind));

  // Characters
  SQLLEN buf_len = sizeof(SQLCHAR) * 2;
  SQLLEN char_val_ind;
  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 25, SQL_C_CHAR, 0, buf_len, &char_val_ind));

  // Execute query and fetch data once since there is only 1 row.
  std::wstring wsql = this->GetQueryAllDataTypes();
  std::vector<SQLWCHAR> sql0(wsql.begin(), wsql.end());

  ASSERT_EQ(SQL_SUCCESS,
            SQLExecDirect(this->stmt, &sql0[0], static_cast<SQLINTEGER>(sql0.size())));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  // Verify values for indicator pointer
  // Signed Tiny Int
  EXPECT_EQ(1, stiny_int_ind);

  // Char array
  EXPECT_EQ(1, char_val_ind);
}

TYPED_TEST(StatementTest, TestSQLBindColIndicatorOnlySQLUnbind) {
  // Verify driver supports valid indicator pointer after unbinding all columns

  // Numeric Types

  // Signed Tiny Int
  int8_t stiny_int_val;
  SQLLEN stiny_int_ind;
  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 1, SQL_C_STINYINT, &stiny_int_val, 0, &stiny_int_ind));

  // Characters
  SQLCHAR char_val[2];
  SQLLEN buf_len = sizeof(SQLCHAR) * 2;
  SQLLEN char_val_ind;
  ASSERT_EQ(SQL_SUCCESS,
            SQLBindCol(this->stmt, 25, SQL_C_CHAR, &char_val, buf_len, &char_val_ind));

  // Driver should still be able to execute queries after unbinding columns
  EXPECT_EQ(SQL_SUCCESS, SQLFreeStmt(this->stmt, SQL_UNBIND));

  // Execute query and fetch data once since there is only 1 row.
  std::wstring wsql = this->GetQueryAllDataTypes();
  std::vector<SQLWCHAR> sql0(wsql.begin(), wsql.end());

  ASSERT_EQ(SQL_SUCCESS,
            SQLExecDirect(this->stmt, &sql0[0], static_cast<SQLINTEGER>(sql0.size())));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  // GH-47021 TODO: implement driver to return indicator value when data pointer is null
  // and uncomment the checks Verify values for indicator pointer Signed Tiny Int
  // EXPECT_EQ(1, stiny_int_ind);

  // Char array
  // EXPECT_EQ(1, char_val_ind);
}

TYPED_TEST(StatementTest, TestSQLExtendedFetchRowFetching) {
  // Set SQL_ROWSET_SIZE to fetch 3 rows at once

  constexpr SQLULEN rows = 3;
  SQLINTEGER val[rows];
  SQLLEN buf_len = sizeof(val);
  SQLLEN ind[rows];

  // Same variable will be used for column 1, the value of `val`
  // should be updated after every SQLFetch call.
  ASSERT_EQ(SQL_SUCCESS, SQLBindCol(this->stmt, 1, SQL_C_LONG, val, buf_len, ind));

  ASSERT_EQ(SQL_SUCCESS, SQLSetStmtAttr(this->stmt, SQL_ROWSET_SIZE,
                                        reinterpret_cast<SQLPOINTER>(rows), 0));

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql,
                              LR"(
   SELECT 1 AS small_table
   UNION ALL
   SELECT 2
   UNION ALL
   SELECT 3;
 )");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  // Fetch row 1-3.
  SQLULEN row_count;
  SQLUSMALLINT row_status[rows];

  ASSERT_EQ(SQL_SUCCESS,
            SQLExtendedFetch(this->stmt, SQL_FETCH_NEXT, 0, &row_count, row_status));
  EXPECT_EQ(3, row_count);

  for (SQLULEN i = 0; i < rows; i++) {
    EXPECT_EQ(SQL_SUCCESS, row_status[i]);
  }

  // Verify 1 is returned for row 1
  EXPECT_EQ(1, val[0]);
  // Verify 2 is returned for row 2
  EXPECT_EQ(2, val[1]);
  // Verify 3 is returned for row 3
  EXPECT_EQ(3, val[2]);

  // Verify result set has no more data beyond row 3
  SQLULEN row_count2;
  SQLUSMALLINT row_status2[rows];
  EXPECT_EQ(SQL_NO_DATA,
            SQLExtendedFetch(this->stmt, SQL_FETCH_NEXT, 0, &row_count2, row_status2));
}

TEST_F(StatementRemoteTest, DISABLED_TestSQLExtendedFetchQueryNullIndicator) {
  // GH-47110: SQLExtendedFetch should return SQL_SUCCESS_WITH_INFO for 22002
  // Limitation on mock test server prevents null from working properly, so use remote
  // server instead. Mock server has type `DENSE_UNION` for null column data.
  SQLINTEGER val;

  ASSERT_EQ(SQL_SUCCESS, SQLBindCol(this->stmt, 1, SQL_C_LONG, &val, 0, nullptr));

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT null as null_col;");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  SQLULEN row_count1;
  SQLUSMALLINT row_status1[1];

  // SQLExtendedFetch should return SQL_SUCCESS_WITH_INFO for 22002 state
  ASSERT_EQ(SQL_SUCCESS_WITH_INFO,
            SQLExtendedFetch(this->stmt, SQL_FETCH_NEXT, 0, &row_count1, row_status1));
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorState22002);
}

TYPED_TEST(StatementTest, TestSQLMoreResultsNoData) {
  // Verify SQLMoreResults returns SQL_NO_DATA by default.

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT 1;");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_NO_DATA, SQLMoreResults(this->stmt));

  // SQLMoreResults closes the current cursor when there is no next result.
  ASSERT_EQ(SQL_ERROR, SQLCloseCursor(this->stmt));
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorState24000);
}

TYPED_TEST(StatementTest, TestSQLMoreResultsWithoutQuery) {
  ASSERT_EQ(SQL_NO_DATA, SQLMoreResults(this->stmt));
}

TYPED_TEST(StatementTest, TestDriverManagerSQLFetchWithoutCursor) {
  ASSERT_EQ(SQL_ERROR, SQLFetch(this->stmt));
#ifdef __APPLE__
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateS1010);
#else
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateHY010);
#endif
}

TYPED_TEST(StatementTest, TestDriverManagerSQLGetDataWithoutCursor) {
  SQLINTEGER value;
  SQLLEN indicator;
  ASSERT_EQ(SQL_ERROR,
            SQLGetData(this->stmt, 1, SQL_C_LONG, &value, sizeof(value), &indicator));
#ifdef __APPLE__
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateS1010);
#else
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateHY010);
#endif
}

TYPED_TEST(StatementTest, TestSQLNativeSqlReturnsInputString) {
  SQLWCHAR buf[1024];
  SQLINTEGER buf_char_len = sizeof(buf) / GetSqlWCharSize();
  ASSIGN_SQLWCHAR_ARR_AND_LEN(input_str, L"SELECT * FROM mytable WHERE id == 1");
  SQLINTEGER output_char_len = 0;

  ASSERT_EQ(SQL_SUCCESS, SQLNativeSql(this->conn, input_str, input_str_len, buf,
                                      buf_char_len, &output_char_len));

  EXPECT_EQ(input_str_len, output_char_len);

  // returned length is in characters
  std::wstring returned_string(buf, buf + output_char_len);

  std::wstring input = ConvertToWString(input_str, input_str_len);
  EXPECT_EQ(input, returned_string);
}

TYPED_TEST(StatementTest, TestSQLNativeSqlReturnsNTSInputString) {
  SQLWCHAR buf[1024];
  SQLINTEGER buf_char_len = sizeof(buf) / GetSqlWCharSize();
  ASSIGN_SQLWCHAR_ARR_AND_LEN(input_str, L"SELECT * FROM mytable WHERE id == 1");
  SQLINTEGER output_char_len = 0;

  ASSERT_EQ(SQL_SUCCESS, SQLNativeSql(this->conn, input_str, SQL_NTS, buf, buf_char_len,
                                      &output_char_len));

  EXPECT_EQ(input_str_len, output_char_len);

  // returned length is in characters
  std::wstring returned_string(buf, buf + output_char_len);

  std::wstring expected_string = ConvertToWString(input_str, input_str_len);
  EXPECT_EQ(expected_string, returned_string);
}

TYPED_TEST(StatementTest, TestSQLNativeSqlReturnsInputStringLength) {
  ASSIGN_SQLWCHAR_ARR_AND_LEN(input_str, L"SELECT * FROM mytable WHERE id == 1");
  SQLINTEGER output_char_len = 0;

  ASSERT_EQ(SQL_SUCCESS, SQLNativeSql(this->conn, input_str, input_str_len, nullptr, 0,
                                      &output_char_len));

  EXPECT_EQ(input_str_len, output_char_len);

  ASSERT_EQ(SQL_SUCCESS,
            SQLNativeSql(this->conn, input_str, SQL_NTS, nullptr, 0, &output_char_len));

  EXPECT_EQ(input_str_len, output_char_len);
}

TYPED_TEST(StatementTest, TestSQLNativeSqlReturnsTruncatedString) {
  const SQLINTEGER small_buf_size_in_char = 11;
  SQLWCHAR small_buf[small_buf_size_in_char];
  SQLINTEGER small_buf_char_len = sizeof(small_buf) / GetSqlWCharSize();
  ASSIGN_SQLWCHAR_ARR_AND_LEN(input_str, L"SELECT * FROM mytable WHERE id == 1");
  SQLINTEGER output_char_len = 0;

  // Create expected return string based on buf size
  SQLWCHAR expected_string_buf[small_buf_size_in_char];
  std::copy(input_str, input_str + 10, expected_string_buf);
  expected_string_buf[10] = L'\0';
  std::wstring expected_string(expected_string_buf,
                               expected_string_buf + small_buf_size_in_char);

  ASSERT_EQ(SQL_SUCCESS_WITH_INFO,
            SQLNativeSql(this->conn, input_str, input_str_len, small_buf,
                         small_buf_char_len, &output_char_len));
  VerifyOdbcErrorState(SQL_HANDLE_DBC, this->conn, kErrorState01004);

  // Returned text length represents full string char length regardless of truncation
  EXPECT_EQ(input_str_len, output_char_len);

  std::wstring returned_string(small_buf, small_buf + small_buf_char_len);

  EXPECT_EQ(expected_string, returned_string);
}

TYPED_TEST(StatementTest, TestSQLNativeSqlReturnsErrorOnBadInputs) {
  SQLWCHAR buf[1024];
  SQLINTEGER buf_char_len = sizeof(buf) / GetSqlWCharSize();
  ASSIGN_SQLWCHAR_ARR_AND_LEN(input_str, L"SELECT * FROM mytable WHERE id == 1");
  SQLINTEGER output_char_len = 0;

  ASSERT_EQ(SQL_ERROR, SQLNativeSql(this->conn, nullptr, input_str_len, buf, buf_char_len,
                                    &output_char_len));
  VerifyOdbcErrorState(SQL_HANDLE_DBC, this->conn, kErrorStateHY009);

  ASSERT_EQ(SQL_ERROR, SQLNativeSql(this->conn, input_str, -100, buf, buf_char_len,
                                    &output_char_len));
#ifdef __APPLE__
  VerifyOdbcErrorState(SQL_HANDLE_DBC, this->conn, kErrorStateS1090);
#else
  VerifyOdbcErrorState(SQL_HANDLE_DBC, this->conn, kErrorStateHY090);
#endif  // __APPLE__
}

TYPED_TEST(StatementTest, SQLNumResultColsReturnsColumnsOnSelect) {
  SQLSMALLINT column_count = 0;
  SQLSMALLINT expected_value = 3;
  ASSIGN_SQLWCHAR_ARR_AND_LEN(sql_query, L"SELECT 1 AS col1, 'One' AS col2, 3 AS col3");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, sql_query, sql_query_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  CheckIntColumn(this->stmt, 1, 1);
  CheckStringColumnW(this->stmt, 2, L"One");
  CheckIntColumn(this->stmt, 3, 3);

  ASSERT_EQ(SQL_SUCCESS, SQLNumResultCols(this->stmt, &column_count));

  EXPECT_EQ(expected_value, column_count);
}

TYPED_TEST(StatementTest, SQLNumResultColsReturnsSuccessOnNullptr) {
  ASSIGN_SQLWCHAR_ARR_AND_LEN(sql_query, L"SELECT 1 AS col1, 'One' AS col2, 3 AS col3");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, sql_query, sql_query_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  CheckIntColumn(this->stmt, 1, 1);
  CheckStringColumnW(this->stmt, 2, L"One");
  CheckIntColumn(this->stmt, 3, 3);

  ASSERT_EQ(SQL_SUCCESS, SQLNumResultCols(this->stmt, nullptr));
}

TYPED_TEST(StatementTest, SQLNumResultColsFunctionSequenceErrorOnNoQuery) {
  SQLSMALLINT column_count = 0;
  SQLSMALLINT expected_value = 0;

  ASSERT_EQ(SQL_ERROR, SQLNumResultCols(this->stmt, &column_count));
#ifdef __APPLE__
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateS1010);
#else
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateHY010);
#endif  // __APPLE__

  ASSERT_EQ(SQL_ERROR, SQLNumResultCols(this->stmt, &column_count));
#ifdef __APPLE__
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateS1010);
#else
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateHY010);
#endif  // __APPLE__

  ASSERT_EQ(expected_value, column_count);
}

TYPED_TEST(StatementTest, SQLRowCountReturnsNegativeOneOnSelect) {
  SQLLEN row_count = 0;
  SQLLEN expected_value = -1;
  ASSIGN_SQLWCHAR_ARR_AND_LEN(sql_query, L"SELECT 1 AS col1, 'One' AS col2, 3 AS col3");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, sql_query, sql_query_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  CheckIntColumn(this->stmt, 1, 1);
  CheckStringColumnW(this->stmt, 2, L"One");
  CheckIntColumn(this->stmt, 3, 3);

  ASSERT_EQ(SQL_SUCCESS, SQLRowCount(this->stmt, &row_count));

  EXPECT_EQ(expected_value, row_count);
}

TYPED_TEST(StatementTest, SQLRowCountReturnsSuccessOnNullptr) {
  ASSIGN_SQLWCHAR_ARR_AND_LEN(sql_query, L"SELECT 1 AS col1, 'One' AS col2, 3 AS col3");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, sql_query, sql_query_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt));

  CheckIntColumn(this->stmt, 1, 1);
  CheckStringColumnW(this->stmt, 2, L"One");
  CheckIntColumn(this->stmt, 3, 3);

  ASSERT_EQ(SQL_SUCCESS, SQLRowCount(this->stmt, nullptr));
}

TYPED_TEST(StatementTest, SQLRowCountFunctionSequenceErrorOnNoQuery) {
  SQLLEN row_count = 0;
#ifdef __linux__
  SQLLEN expected_value = -1;
#else  // Windows & Mac
  SQLLEN expected_value = 0;
#endif

  ASSERT_EQ(SQL_ERROR, SQLRowCount(this->stmt, &row_count));
#ifdef __APPLE__
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateS1010);
#else
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateHY010);
#endif  // __APPLE__

  EXPECT_EQ(expected_value, row_count);
}

TYPED_TEST(StatementTest, TestSQLFreeStmtSQLClose) {
  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT 1;");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLFreeStmt(this->stmt, SQL_CLOSE));
}

TYPED_TEST(StatementTest, TestSQLCloseCursor) {
  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT 1;");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLCloseCursor(this->stmt));
}

TYPED_TEST(StatementTest, TestSQLFreeStmtSQLCloseWithoutCursor) {
  // Verify SQLFreeStmt(SQL_CLOSE) does not throw error with invalid cursor

  ASSERT_EQ(SQL_SUCCESS, SQLFreeStmt(this->stmt, SQL_CLOSE));
}

TYPED_TEST(StatementTest, TestSQLCloseCursorWithoutCursor) {
  ASSERT_EQ(SQL_ERROR, SQLCloseCursor(this->stmt));

  // Verify invalid cursor error state is returned
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorState24000);
}

TYPED_TEST(StatementTest, TestSQLCancelBeforeQuery) {
  ASSERT_EQ(SQL_SUCCESS, SQLCancel(this->stmt));

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT 1;");
  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));
  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt))
      << GetOdbcErrorMessage(SQL_HANDLE_STMT, this->stmt);

  SQLINTEGER val;
  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 1, SQL_C_LONG, &val, 0, nullptr));
  EXPECT_EQ(1, val);
}

TYPED_TEST(StatementTest, TestSQLCancelOnIdleStatement) {
  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT 1;");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(this->stmt, wsql, wsql_len));

  ASSERT_EQ(SQL_SUCCESS, SQLCancel(this->stmt));

#ifdef _WIN32
  // The Windows Driver Manager forwards SQLCancel straight to the driver, and per
  // ODBC 3.5 it has no effect when no fetch is in progress: the cursor stays open
  // and fetching proceeds normally.
  ASSERT_EQ(SQL_SUCCESS, SQLFetch(this->stmt))
      << GetOdbcErrorMessage(SQL_HANDLE_STMT, this->stmt);

  SQLINTEGER val;
  ASSERT_EQ(SQL_SUCCESS, SQLGetData(this->stmt, 1, SQL_C_LONG, &val, 0, nullptr));
  EXPECT_EQ(1, val);
#else
  // unixODBC and iODBC instead apply the legacy ODBC 2.x behavior unconditionally:
  // SQLCancel with no function in progress and an open cursor closes that cursor,
  // the same as SQLFreeStmt(SQL_CLOSE), before the call ever reaches the driver.
  // This is a Driver Manager limitation that the driver cannot prevent.
  ASSERT_EQ(SQL_ERROR, SQLFetch(this->stmt));
#  ifdef __APPLE__
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateS1010);
#  else
  VerifyOdbcErrorState(SQL_HANDLE_STMT, this->stmt, kErrorStateHY010);
#  endif  // __APPLE__
#endif    // _WIN32
}

// GH-55800 TODO: Implement mock server that can run an interruptible query, and add a
// test that cancels it and verifies execution actually stops server-side.

namespace {

class BlockingDoGetFlightSqlServer;

// Wraps a FlightDataStream so its first Next() call blocks until released.
class BlockingFlightDataStream : public FlightDataStream {
 public:
  BlockingFlightDataStream(std::unique_ptr<FlightDataStream> inner,
                           BlockingDoGetFlightSqlServer* server)
      : inner_(std::move(inner)), server_(server) {}

  std::shared_ptr<Schema> schema() override { return inner_->schema(); }
  arrow::Result<FlightPayload> GetSchemaPayload() override {
    return inner_->GetSchemaPayload();
  }
  arrow::Result<FlightPayload> Next() override;
  Status Close() override { return inner_->Close(); }

 private:
  std::unique_ptr<FlightDataStream> inner_;
  BlockingDoGetFlightSqlServer* server_;
  bool blocked_once_ = false;
};

// A Flight SQL server, used only for `TestSQLCancelDuringFetch`,
// that always returns the same single-row result and can withhold that
// row until released.
class BlockingDoGetFlightSqlServer : public FlightSqlServerBase {
 public:
  static arrow::Result<std::shared_ptr<BlockingDoGetFlightSqlServer>> Create() {
    return std::make_shared<BlockingDoGetFlightSqlServer>();
  }

  // The single-column schema every query returns, regardless of its SQL text.
  static std::shared_ptr<Schema> RowSchema() { return schema({field("x", int32())}); }

  // The next DoGetPreparedStatement() call blocks until ReleaseBlockedDoGet().
  void ArmBlockOnNextDoGet() {
    std::lock_guard<std::mutex> lock(mutex_);
    armed_ = true;
  }

  // Waits until the armed DoGet has reached the block point. Returns false on
  // timeout.
  bool WaitUntilDoGetBlocked(std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lock(mutex_);
    return cv_.wait_for(lock, timeout, [this] { return blocked_; });
  }

  // Releases a DoGet currently paused by the armed block. Safe to call even if
  // nothing is blocked.
  void ReleaseBlockedDoGet() {
    std::lock_guard<std::mutex> lock(mutex_);
    released_ = true;
    cv_.notify_all();
  }

  // SQLExecDirect() always prepares then executes, so only the prepared-statement
  // RPCs below are ever used.
  arrow::Result<ActionCreatePreparedStatementResult> CreatePreparedStatement(
      const ServerCallContext& context,
      const ActionCreatePreparedStatementRequest& request) override {
    return ActionCreatePreparedStatementResult{RowSchema(), arrow::schema({}),
                                               "single-row"};
  }

  Status ClosePreparedStatement(
      const ServerCallContext& context,
      const ActionClosePreparedStatementRequest& request) override {
    return Status::OK();
  }

  arrow::Result<std::unique_ptr<FlightInfo>> GetFlightInfoPreparedStatement(
      const ServerCallContext& context, const PreparedStatementQuery& command,
      const FlightDescriptor& descriptor) override {
    std::vector<FlightEndpoint> endpoints{
        FlightEndpoint{Ticket{descriptor.cmd}, {}, std::nullopt, ""}};
    ARROW_ASSIGN_OR_RAISE(
        auto info, FlightInfo::Make(*RowSchema(), descriptor, endpoints, 1, -1, false));
    return std::make_unique<FlightInfo>(std::move(info));
  }

  arrow::Result<std::unique_ptr<FlightDataStream>> DoGetPreparedStatement(
      const ServerCallContext& context, const PreparedStatementQuery& command) override {
    auto batch = RecordBatchFromJSON(RowSchema(), "[[1]]");
    ARROW_ASSIGN_OR_RAISE(auto reader,
                          arrow::RecordBatchReader::Make({batch}, RowSchema()));
    std::unique_ptr<FlightDataStream> stream =
        std::make_unique<RecordBatchStream>(reader);

    bool should_block;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      should_block = armed_;
      armed_ = false;
    }
    if (!should_block) {
      return stream;
    }
    return std::make_unique<BlockingFlightDataStream>(std::move(stream), this);
  }

  // Called by BlockingFlightDataStream's first Next() call.
  void BlockUntilReleased() {
    std::unique_lock<std::mutex> lock(mutex_);
    blocked_ = true;
    cv_.notify_all();
    cv_.wait(lock, [this] { return released_; });
    blocked_ = false;
    released_ = false;
  }

 private:
  std::mutex mutex_;
  std::condition_variable cv_;
  bool armed_ = false;
  bool blocked_ = false;
  bool released_ = false;
};

arrow::Result<FlightPayload> BlockingFlightDataStream::Next() {
  if (!blocked_once_) {
    blocked_once_ = true;
    server_->BlockUntilReleased();
  }
  return inner_->Next();
}

// Regression test for GH-55790: SQLCancel must be safe to call from another thread
// and must stop an in-progress fetch promptly. The mock and remote fixtures below
// checks its own captured SQLSTATE.
void RunSQLCancelDuringFetchTest(SQLHSTMT stmt, std::string* captured_error_state_out) {
  // A plain (non-recursive) CTE cross-joined with itself a few times, to produce
  // a large result set (20^4 = 160000 rows) using only portable SQL.
  ASSIGN_SQLWCHAR_ARR_AND_LEN(
      wsql,
      L"WITH v(x) AS (VALUES (1),(2),(3),(4),(5),(6),(7),(8),(9),(10),"
      L"(11),(12),(13),(14),(15),(16),(17),(18),(19),(20)) "
      L"SELECT a.x FROM v a CROSS JOIN v b CROSS JOIN v c CROSS JOIN v d;");

  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(stmt, wsql, wsql_len))
      << GetOdbcErrorMessage(SQL_HANDLE_STMT, stmt);

  std::atomic<bool> fetch_started{false};
  std::atomic<bool> fetch_done{false};
  std::atomic<int> rows_fetched{0};
  std::atomic<SQLRETURN> final_rc{SQL_SUCCESS};
  std::string& captured_error_state = *captured_error_state_out;
  // cancel_mutex prevents a late SQLCancel() from overwriting the real fetch error.
  std::mutex cancel_mutex;
  bool stop_cancelling = false;
  std::thread fetch_thread([&]() {
    fetch_started = true;
    SQLINTEGER val;
    while (true) {
      SQLRETURN rc = SQLFetch(stmt);
      if (rc != SQL_SUCCESS) {
        final_rc = rc;
        std::lock_guard<std::mutex> lock(cancel_mutex);
        stop_cancelling = true;
        captured_error_state = GetOdbcErrorState(SQL_HANDLE_STMT, stmt);
        break;
      }
      rc = SQLGetData(stmt, 1, SQL_C_LONG, &val, 0, nullptr);
      if (rc != SQL_SUCCESS) {
        final_rc = rc;
        std::lock_guard<std::mutex> lock(cancel_mutex);
        stop_cancelling = true;
        captured_error_state = GetOdbcErrorState(SQL_HANDLE_STMT, stmt);
        break;
      }
      rows_fetched++;
    }
    fetch_done = true;
  });
  // Guarantee fetch_thread is always joined
  struct JoinOnExit {
    std::thread& t;
    ~JoinOnExit() {
      if (t.joinable()) {
        t.join();
      }
    }
  } join_fetch_thread_on_exit{fetch_thread};

  while (!fetch_started) {
    std::this_thread::yield();
  }

  // The mock server returns rows so quickly that SQLCancel()
  // may not run before the fetch finishes. Keep calling it until
  // the fetch stops, with each call protected by cancel_mutex.
  while (!fetch_done.load()) {
    std::lock_guard<std::mutex> lock(cancel_mutex);
    if (stop_cancelling) {
      break;
    }
    SQLCancel(stmt);
  }

  fetch_thread.join();

  // The cancel should have interrupted the fetch well before all 160000 rows were
  // read, and the interrupted call must report an error.
  EXPECT_LT(rows_fetched.load(), 160000);
  ASSERT_EQ(SQL_ERROR, final_rc.load());
}
}  // namespace

// This mock test uses its own dedicated, blockable server, so SQLCancel() always
// occurs during an actively running fetch, and HY008 is the only possible value.
TEST_F(StatementMockTest, TestSQLCancelDuringFetch) {
  ASSERT_OK_AND_ASSIGN(auto location, Location::ForGrpcTcp("0.0.0.0", 0));
  arrow::flight::FlightServerOptions options(location);
  ASSERT_OK_AND_ASSIGN(auto server, BlockingDoGetFlightSqlServer::Create());
  ASSERT_OK(server->Init(options));
  struct ShutdownServerOnExit {
    BlockingDoGetFlightSqlServer* server;
    ~ShutdownServerOnExit() {
      EXPECT_OK(server->Shutdown());
      EXPECT_OK(server->Wait());
    }
  } shutdown_server_on_exit{server.get()};

  std::string connect_str =
      "driver={Apache Arrow Flight SQL ODBC Driver};HOST=localhost;port=" +
      std::to_string(server->port()) + ";useEncryption=false;UseWideChar=true;";

  SQLHENV env = SQL_NULL_HENV;
  SQLHDBC conn = SQL_NULL_HDBC;
  ASSERT_NO_FATAL_FAILURE(ODBCTestBase::Connect(connect_str, env, conn));
  struct DisconnectOnExit {
    SQLHENV& env;
    SQLHDBC& conn;
    ~DisconnectOnExit() { ODBCTestBase::Disconnect(env, conn); }
  } disconnect_on_exit{env, conn};

  SQLHSTMT stmt = SQL_NULL_HSTMT;
  ASSERT_EQ(SQL_SUCCESS, SQLAllocHandle(SQL_HANDLE_STMT, conn, &stmt));
  struct FreeStmtOnExit {
    SQLHSTMT stmt;
    ~FreeStmtOnExit() { SQLFreeHandle(SQL_HANDLE_STMT, stmt); }
  } free_stmt_on_exit{stmt};

  server->ArmBlockOnNextDoGet();

  ASSIGN_SQLWCHAR_ARR_AND_LEN(wsql, L"SELECT 1;");
  ASSERT_EQ(SQL_SUCCESS, SQLExecDirect(stmt, wsql, wsql_len))
      << GetOdbcErrorMessage(SQL_HANDLE_STMT, stmt);

  std::atomic<bool> fetch_started{false};
  std::atomic<SQLRETURN> final_rc{SQL_SUCCESS};
  std::string captured_error_state;
  // `cancel_mutex` protects the actual fetch error from a late `SQLCancel()` call.
  // It remains locked while the code updates `stop_cancelling` and reads the
  // diagnostic state. This prevents `SQLCancel()` from running between the return of
  //`SQLFetch()` and the diagnostic capture by `GetOdbcErrorState()`.
  std::mutex cancel_mutex;
  bool stop_cancelling = false;
  std::thread fetch_thread([&]() {
    fetch_started = true;
    SQLRETURN rc = SQLFetch(stmt);
    final_rc = rc;
    std::lock_guard<std::mutex> lock(cancel_mutex);
    stop_cancelling = true;
    if (rc != SQL_SUCCESS) {
      captured_error_state = GetOdbcErrorState(SQL_HANDLE_STMT, stmt);
    }
  });
  // Guarantee the fetch thread is always released and joined, even on an ASSERT
  // failure below.
  struct ReleaseAndJoinOnExit {
    BlockingDoGetFlightSqlServer* server;
    std::thread& t;
    ~ReleaseAndJoinOnExit() {
      server->ReleaseBlockedDoGet();
      if (t.joinable()) {
        t.join();
      }
    }
  } release_and_join_on_exit{server.get(), fetch_thread};

  // Confirm no row has been delivered yet and SQLFetch() has been dispatched.
  ASSERT_TRUE(server->WaitUntilDoGetBlocked(std::chrono::seconds(10)))
      << "Mock server never reached the DoGet() block point";
  while (!fetch_started.load()) {
    std::this_thread::yield();
  }

  // `fetch_in_progress_` may not be set yet, so retry until `SQLCancel()`
  // interrupts the fetch. Each attempt holds `cancel_mutex`, keeping it
  // synchronized with the fetch thread’s diagnostic capture above.
  for (int attempt = 0; attempt < 10000; ++attempt) {
    {
      std::lock_guard<std::mutex> lock(cancel_mutex);
      if (stop_cancelling) {
        break;
      }
      ASSERT_EQ(SQL_SUCCESS, SQLCancel(stmt));
    }
    std::this_thread::yield();
  }

  server->ReleaseBlockedDoGet();
  fetch_thread.join();

  ASSERT_EQ(SQL_ERROR, final_rc.load());
  EXPECT_EQ(kErrorStateHY008, captured_error_state);
}

// TODO(GH-55800): can't block the remote server like the mock fixture above, so this
// still races SQLCancel() and must tolerate several SQLSTATEs. Narrow this to one
// specific error per platform once cancelling a query stops it server-side.
TEST_F(StatementRemoteTest, TestSQLCancelDuringFetch) {
  std::string captured_error_state;
  RunSQLCancelDuringFetchTest(this->stmt, &captured_error_state);
#ifdef _WIN32
  EXPECT_EQ(kErrorStateEmpty, captured_error_state);
#elif defined(__APPLE__)
  EXPECT_THAT(captured_error_state,
              ::testing::AnyOf(kErrorStateHY008, kErrorStateS1010, kErrorStateEmpty));
#else  // Linux
  EXPECT_THAT(captured_error_state, ::testing::AnyOf(kErrorStateHY008, kErrorStateHY010,
                                                     kErrorStateNoDiagnostic));
#endif
}

}  // namespace arrow::flight::sql::odbc
