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

#pragma once

#include <stdint.h>
#include <string>
#include "arrow/flight/sql/odbc/odbc_impl/platform.h"
#include "arrow/flight/sql/odbc/odbc_impl/spi/connection.h"

#if defined _WIN32
// winuser.h needs to be included after windows.h, which is defined in platform.h
#  include <winuser.h>
#endif

namespace arrow::flight::sql::odbc {
namespace config {

#define TRUE_STR "true"
#define FALSE_STR "false"

/**
 * ODBC configuration abstraction.
 */
class Configuration {
 public:
  /**
   * Default constructor.
   */
  Configuration();

  /**
   * Destructor.
   */
  ~Configuration();

  void LoadDefaults();
  void LoadDsn(const std::string& dsn);

  void Clear();
  bool IsSet(std::string_view key) const;
  const std::string& Get(std::string_view key) const;
  void Set(std::string_view key, const std::wstring& wvalue);
  void Set(std::string_view key, const std::string& value);
  void Emplace(std::string_view key, std::string&& value);
  /**
   * Get properties map.
   */
  const Connection::ConnPropertyMap& GetProperties() const;

  /**
   * Get the keys shown in "Advanced properties" table from Windows DSN Window.
   */
  std::vector<std::string> GetCustomKeys() const;

 private:
  Connection::ConnPropertyMap properties_;
};

}  // namespace config
}  // namespace arrow::flight::sql::odbc
