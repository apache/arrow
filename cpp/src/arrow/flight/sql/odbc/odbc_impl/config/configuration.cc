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

#include "arrow/flight/sql/odbc/odbc_impl/config/configuration.h"

#include "arrow/flight/sql/odbc/odbc_impl/attribute_utils.h"
#include "arrow/flight/sql/odbc/odbc_impl/util.h"
#include "arrow/result.h"
#include "arrow/util/utf8.h"

#include <odbcinst.h>
#include <boost/range/adaptor/map.hpp>
#include <boost/range/algorithm/copy.hpp>
#include <iterator>
#include <sstream>

using ODBC::SetAttributeSQLWCHAR;

namespace arrow::flight::sql::odbc {
namespace config {
static const char DEFAULT_DSN[] = "Apache Arrow Flight SQL";
static const char DEFAULT_ENABLE_ENCRYPTION[] = TRUE_STR;
static const char DEFAULT_USE_CERT_STORE[] = TRUE_STR;
static const char DEFAULT_DISABLE_CERT_VERIFICATION[] = FALSE_STR;

namespace {
std::string ReadDsnString(const std::string& dsn, const std::string_view& key,
                          const std::string& dflt = "") {
  CONVERT_SQLWCHAR_STR(wdsn, dsn);
  CONVERT_SQLWCHAR_STR(wkey, key);
  CONVERT_SQLWCHAR_STR(wdflt, dflt);

#define BUFFER_SIZE (1024)
  std::vector<SQLWCHAR> buf(BUFFER_SIZE);
  int ret = SQLGetPrivateProfileString(
      reinterpret_cast<LPCWSTR>(wdsn.c_str()), reinterpret_cast<LPCWSTR>(wkey.c_str()),
      reinterpret_cast<LPCWSTR>(wdflt.c_str()), buf.data(), static_cast<int>(buf.size()),
      ODBC_INI);

  if (ret > BUFFER_SIZE) {
    // If there wasn't enough space, try again with the right size buffer.
    buf.resize(ret + 1);
    ret = SQLGetPrivateProfileString(reinterpret_cast<LPCWSTR>(wdsn.c_str()),
                                     reinterpret_cast<LPCWSTR>(wkey.c_str()),
                                     reinterpret_cast<LPCWSTR>(wdflt.c_str()), buf.data(),
                                     static_cast<int>(buf.size()), ODBC_INI);
  }

  std::string result("");
  SetAttributeSQLWCHAR(buf.data(), ret * static_cast<SQLINTEGER>(GetSqlWCharSize()),
                       result);
  return result;
}

void RemoveAllKnownKeys(std::vector<std::string>& keys) {
  // Remove all known DSN keys from the passed in set of keys, case insensitively.
  keys.erase(std::remove_if(keys.begin(), keys.end(),
                            [&](auto& x) {
                              return std::find_if(
                                         FlightSqlConnection::ALL_KEYS.begin(),
                                         FlightSqlConnection::ALL_KEYS.end(),
                                         [&](auto& s) { return boost::iequals(x, s); }) !=
                                     FlightSqlConnection::ALL_KEYS.end();
                            }),
             keys.end());
}

std::vector<std::string> ReadAllKeys(const std::string& dsn) {
  CONVERT_SQLWCHAR_STR(wdsn, dsn);

  std::vector<SQLWCHAR> buf(BUFFER_SIZE);

  int ret = SQLGetPrivateProfileString(reinterpret_cast<LPCWSTR>(wdsn.c_str()), NULL,
                                       reinterpret_cast<LPCWSTR>(L""), buf.data(),
                                       static_cast<int>(buf.size()), ODBC_INI);

  if (ret > BUFFER_SIZE) {
    // If there wasn't enough space, try again with the right size buffer.
    buf.resize(ret + 1);
    ret = SQLGetPrivateProfileString(reinterpret_cast<LPCWSTR>(wdsn.c_str()), NULL,
                                     reinterpret_cast<LPCWSTR>(L""), buf.data(),
                                     static_cast<int>(buf.size()), ODBC_INI);
  }

  // When you pass NULL to SQLGetPrivateProfileString it gives back a \0 delimited list of
  // all the keys. The below loop simply tokenizes all the keys and places them into a
  // vector.
  std::vector<std::string> keys;
  SQLWCHAR* begin = buf.data();
  while (begin && *begin != '\0') {
    SQLWCHAR* cur;
    for (cur = begin; *cur != '\0'; ++cur) {
    }

    std::string key("");
    SQLINTEGER key_len = static_cast<SQLINTEGER>(cur - begin);
    SetAttributeSQLWCHAR(begin, key_len * static_cast<SQLINTEGER>(GetSqlWCharSize()),
                         key);
    keys.emplace_back(key);
    begin = ++cur;
  }
  return keys;
}
}  // namespace

Configuration::Configuration() {
  // No-op.
}

Configuration::~Configuration() {
  // No-op.
}

void Configuration::LoadDefaults() {
  Set(FlightSqlConnection::DSN, DEFAULT_DSN);
  Set(FlightSqlConnection::USE_ENCRYPTION, DEFAULT_ENABLE_ENCRYPTION);
  Set(FlightSqlConnection::USE_SYSTEM_TRUST_STORE, DEFAULT_USE_CERT_STORE);
  Set(FlightSqlConnection::DISABLE_CERTIFICATE_VERIFICATION,
      DEFAULT_DISABLE_CERT_VERIFICATION);
}

void Configuration::LoadDsn(const std::string& dsn) {
  // Read keys before reading DSN to minimized unexpected behavior from ODBC driver
  // managers.
  auto customKeys = ReadAllKeys(dsn);

  Set(FlightSqlConnection::DSN, dsn);
  Set(FlightSqlConnection::HOST, ReadDsnString(dsn, FlightSqlConnection::HOST));
  Set(FlightSqlConnection::PORT, ReadDsnString(dsn, FlightSqlConnection::PORT));
  Set(FlightSqlConnection::TOKEN, ReadDsnString(dsn, FlightSqlConnection::TOKEN));
  Set(FlightSqlConnection::UID, ReadDsnString(dsn, FlightSqlConnection::UID));
  Set(FlightSqlConnection::PWD, ReadDsnString(dsn, FlightSqlConnection::PWD));
  Set(FlightSqlConnection::TRUSTED_CERTS,
      ReadDsnString(dsn, FlightSqlConnection::TRUSTED_CERTS));

#ifdef __APPLE__
  // macOS iODBC treats non-empty defaults as the real values when reading from system
  // DSN, so we don't pass defaults on macOS.
  // GH-49387 TODO: enable default values on macOS
  Set(FlightSqlConnection::USE_ENCRYPTION,
      ReadDsnString(dsn, FlightSqlConnection::USE_ENCRYPTION));
  Set(FlightSqlConnection::USE_SYSTEM_TRUST_STORE,
      ReadDsnString(dsn, FlightSqlConnection::USE_SYSTEM_TRUST_STORE));
  Set(FlightSqlConnection::DISABLE_CERTIFICATE_VERIFICATION,
      ReadDsnString(dsn, FlightSqlConnection::DISABLE_CERTIFICATE_VERIFICATION));
#else
  // Windows and Linux
  Set(FlightSqlConnection::USE_ENCRYPTION,
      ReadDsnString(dsn, FlightSqlConnection::USE_ENCRYPTION, DEFAULT_ENABLE_ENCRYPTION));
  Set(FlightSqlConnection::USE_SYSTEM_TRUST_STORE,
      ReadDsnString(dsn, FlightSqlConnection::USE_SYSTEM_TRUST_STORE,
                    DEFAULT_USE_CERT_STORE));
  Set(FlightSqlConnection::DISABLE_CERTIFICATE_VERIFICATION,
      ReadDsnString(dsn, FlightSqlConnection::DISABLE_CERTIFICATE_VERIFICATION,
                    DEFAULT_DISABLE_CERT_VERIFICATION));
#endif  // __APPLE__

  Set(FlightSqlConnection::STRING_COLUMN_LENGTH,
      ReadDsnString(dsn, FlightSqlConnection::STRING_COLUMN_LENGTH));
  Set(FlightSqlConnection::USE_WIDE_CHAR,
      ReadDsnString(dsn, FlightSqlConnection::USE_WIDE_CHAR));
  Set(FlightSqlConnection::CHUNK_BUFFER_CAPACITY,
      ReadDsnString(dsn, FlightSqlConnection::CHUNK_BUFFER_CAPACITY));

  // "User ID" is the alias of UID that the Microsoft OLE DB to ODBC bridge (MSDASQL)
  // writes.
  Set(FlightSqlConnection::USER_ID, ReadDsnString(dsn, FlightSqlConnection::USER_ID));

  RemoveAllKnownKeys(customKeys);
  for (auto key : customKeys) {
    std::string_view key_sv(key);
    Set(key, ReadDsnString(dsn, key_sv));
  }
}

void Configuration::Clear() { this->properties_.clear(); }

bool Configuration::IsSet(std::string_view key) const {
  return 0 != this->properties_.count(key);
}

const std::string& Configuration::Get(std::string_view key) const {
  const auto itr = this->properties_.find(key);
  if (itr == this->properties_.cend()) {
    static const std::string empty("");
    return empty;
  }
  return itr->second;
}

void Configuration::Set(std::string_view key, const std::wstring& wvalue) {
  CONVERT_UTF8_STR(const std::string value, wvalue);
  Set(key, value);
}

void Configuration::Set(std::string_view key, const std::string& value) {
  const std::string copy = boost::trim_copy(value);
  if (!copy.empty()) {
    this->properties_[std::string(key)] = value;
  }
}

void Configuration::Emplace(std::string_view key, std::string&& value) {
  const std::string copy = boost::trim_copy(value);
  if (!copy.empty()) {
    this->properties_.emplace(std::make_pair(key, std::move(value)));
  }
}

const Connection::ConnPropertyMap& Configuration::GetProperties() const {
  return this->properties_;
}

std::vector<std::string> Configuration::GetCustomKeys() const {
  Connection::ConnPropertyMap copy_props(properties_);
  for (auto& key : FlightSqlConnection::DSN_DIALOG_KEYS) {
    copy_props.erase(std::string(key));
  }
  std::vector<std::string> keys;
  boost::copy(copy_props | boost::adaptors::map_keys, std::back_inserter(keys));
  return keys;
}

}  // namespace config
}  // namespace arrow::flight::sql::odbc
