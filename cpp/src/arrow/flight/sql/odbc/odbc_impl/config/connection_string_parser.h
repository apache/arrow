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

#include <string>

#include "arrow/result.h"
#include "arrow/status.h"

#include "arrow/flight/sql/odbc/odbc_impl/config/configuration.h"

namespace arrow::flight::sql::odbc {
namespace config {

/**
 * ODBC configuration parser abstraction.
 */
class ConnectionStringParser {
 public:
  /**
   * Constructor.
   *
   * @param cfg Configuration.
   */
  explicit ConnectionStringParser(Configuration& cfg);

  /**
   * Destructor.
   */
  ~ConnectionStringParser();

  /**
   * Parse connect string.
   *
   * @param str String to parse.
   * @param len String length.
   * @param delimiter delimiter.
   */
  void ParseConnectionString(const char* str, size_t len, char delimiter);

  /**
   * Parse connect string.
   *
   * @param str String to parse.
   */
  void ParseConnectionString(const std::string& str);

  /**
   * Parse config attributes.
   *
   * @param str String to parse.
   */
  void ParseConfigAttributes(const char* str);

 private:
  ConnectionStringParser(const ConnectionStringParser& parser) = delete;
  ConnectionStringParser& operator=(const ConnectionStringParser&) = delete;

  /** Configuration. */
  Configuration& cfg_;
};

/**
 * Convert a double-NUL-terminated list of NUL-separated wide attribute strings, as passed
 * to ConfigDSNW, to UTF-8 while preserving the embedded NUL separators.
 *
 * Constructing a std::wstring directly from the pointer would stop at the first NUL, so
 * the length of the list is measured up to (and including) its double-NUL terminator
 * before the conversion.
 *
 * @param wattributes Pointer to the double-NUL-terminated wide attribute list. May be
 * NULL, which is treated as an empty list.
 */
arrow::Result<std::string> WideConfigAttributesToUTF8(const wchar_t* wattributes);

/**
 * Convert a double-NUL-terminated wide attribute list and parse it into the given
 * configuration. This is the path used by ConfigDSNW.
 *
 * @param cfg Configuration to populate.
 * @param wattributes Pointer to the double-NUL-terminated wide attribute list. May be
 * NULL, which is treated as an empty list.
 */
arrow::Status ParseWideConfigAttributes(Configuration& cfg, const wchar_t* wattributes);

}  // namespace config
}  // namespace arrow::flight::sql::odbc
