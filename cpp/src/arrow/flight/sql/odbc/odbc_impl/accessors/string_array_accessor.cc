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

#include <boost/locale.hpp>
#if defined(__APPLE__)
#  include <CoreFoundation/CoreFoundation.h>
#endif
#include "arrow/array.h"
#include "arrow/flight/sql/odbc/odbc_impl/encoding.h"

namespace arrow::flight::sql::odbc {
namespace {

#if defined _WIN32
std::string Utf8ToCLocale(const char* utf8_str, int len) {
  thread_local boost::locale::generator g;
  g.locale_cache_enabled(true);
  std::locale loc = g(boost::locale::util::get_system_locale());
  return boost::locale::conv::from_utf<char>(utf8_str, utf8_str + len, loc);
}
#elif defined(__APPLE__)
std::string Utf8ToCLocale(const char* utf8_str, size_t len) {
  CFStringRef str = CFStringCreateWithBytes(
      kCFAllocatorDefault, reinterpret_cast<const UInt8*>(utf8_str),
      static_cast<CFIndex>(len), kCFStringEncodingUTF8, false);
  if (str == nullptr) {
    // Not valid UTF-8, return the bytes untouched
    return std::string(utf8_str, len);
  }

  const CFStringEncoding encoding = CFStringGetSystemEncoding();
  const CFRange range = CFRangeMake(0, CFStringGetLength(str));
  CFIndex converted_length = 0;
  CFStringGetBytes(str, range, encoding, '?', false, nullptr, 0, &converted_length);

  std::string result(static_cast<size_t>(converted_length), '\0');
  CFStringGetBytes(str, range, encoding, '?', false,
                   reinterpret_cast<UInt8*>(result.data()), converted_length, nullptr);
  CFRelease(str);
  return result;
}
#endif

template <typename CHAR_TYPE>
inline RowStatus MoveSingleCellToCharBuffer(
    std::vector<uint8_t>& buffer, int64_t& last_retrieved_arrow_row,
#if defined(_WIN32) || defined(__APPLE__)
    std::string& clocale_str,
#endif
    // GH-56065 enable metadata_settings on macOS only for `UseMacOSEncoding`.
    // Currently metadata_settings is ignored on Windows and Linux
    [[maybe_unused]] const MetadataSettings& metadata_settings, ColumnBinding* binding,
    StringArray* array, int64_t arrow_row, int64_t i, int64_t& value_offset,
    bool update_value_offset, Diagnostics& diagnostics) {
  RowStatus result = RowStatus_SUCCESS;

  // Arrow strings come as UTF-8
  const char* raw_value = array->Value(arrow_row).data();
  const size_t raw_value_length = array->value_length(arrow_row);
  const void* value;

  size_t size_in_bytes;
  if (sizeof(CHAR_TYPE) > sizeof(char)) {
    if (last_retrieved_arrow_row != arrow_row) {
      Utf8ToWcs(raw_value, raw_value_length, &buffer);
      last_retrieved_arrow_row = arrow_row;
    }
    value = buffer.data();
    size_in_bytes = buffer.size();
  } else {
#if defined(_WIN32) || defined(__APPLE__)
    bool convert_to_clocale = true;
#  if defined(__APPLE__)
    convert_to_clocale = metadata_settings.use_macos_encoding;
#  endif // defined(__APPLE__)
    if (convert_to_clocale) {
      // Convert to C locale string
      if (last_retrieved_arrow_row != arrow_row) {
        clocale_str = Utf8ToCLocale(raw_value, raw_value_length);
        last_retrieved_arrow_row = arrow_row;
      }
      value = clocale_str.data();
      size_in_bytes = clocale_str.size();
    } else {
      value = raw_value;
      size_in_bytes = raw_value_length;
    }
#else
    value = raw_value;
    size_in_bytes = raw_value_length;
#endif // defined(_WIN32) || defined(__APPLE__)
  }

  size_t remaining_length = static_cast<size_t>(size_in_bytes - value_offset);
  size_t value_length = std::min(remaining_length, binding->buffer_length);

  auto* byte_buffer = static_cast<char*>(binding->buffer) + i * binding->buffer_length;
  auto* char_buffer = (CHAR_TYPE*)byte_buffer;
  memcpy(char_buffer, ((char*)value) + value_offset, value_length);

  // Write a NUL terminator
  if (binding->buffer_length >= remaining_length + sizeof(CHAR_TYPE)) {
    // The entire remainder of the data was consumed.
    char_buffer[remaining_length / sizeof(CHAR_TYPE)] = '\0';
    if (update_value_offset) {
      // Mark that there's no data remaining.
      value_offset = -1;
    }
  } else {
    result = RowStatus_SUCCESS_WITH_INFO;
    diagnostics.AddTruncationWarning();
    size_t chars_written = binding->buffer_length / sizeof(CHAR_TYPE);
    // If we failed to even write one char, the buffer is too small to hold a
    // NUL-terminator.
    if (chars_written > 0) {
      char_buffer[(chars_written - 1)] = '\0';
      if (update_value_offset) {
        value_offset += binding->buffer_length - sizeof(CHAR_TYPE);
      }
    }
  }

  if (binding->str_len_buffer) {
    binding->str_len_buffer[i] = static_cast<ssize_t>(remaining_length);
  }

  return result;
}

}  // namespace

template <CDataType TARGET_TYPE, typename CHAR_TYPE>
StringArrayFlightSqlAccessor<TARGET_TYPE, CHAR_TYPE>::StringArrayFlightSqlAccessor(
    Array* array)
    : FlightSqlAccessor<StringArray, TARGET_TYPE,
                        StringArrayFlightSqlAccessor<TARGET_TYPE, CHAR_TYPE>>(array),
      last_arrow_row_(-1) {}

template <CDataType TARGET_TYPE, typename CHAR_TYPE>
RowStatus StringArrayFlightSqlAccessor<TARGET_TYPE, CHAR_TYPE>::MoveSingleCellImpl(
    ColumnBinding* binding, int64_t arrow_row, int64_t i, int64_t& value_offset,
    bool update_value_offset, Diagnostics& diagnostics) {
  return MoveSingleCellToCharBuffer<CHAR_TYPE>(buffer_, last_arrow_row_,
#if defined(_WIN32) || defined(__APPLE__)
                                               clocale_str_,
#endif
                                               this->metadata_settings(), binding,
                                               this->GetArray(), arrow_row, i,
                                               value_offset, update_value_offset,
                                               diagnostics);
}

template <CDataType TARGET_TYPE, typename CHAR_TYPE>
size_t StringArrayFlightSqlAccessor<TARGET_TYPE, CHAR_TYPE>::GetCellLengthImpl(
    ColumnBinding* binding) const {
  return binding->buffer_length;
}

template class StringArrayFlightSqlAccessor<CDataType_CHAR, char>;
template class StringArrayFlightSqlAccessor<CDataType_WCHAR, char16_t>;
template class StringArrayFlightSqlAccessor<CDataType_WCHAR, char32_t>;

}  // namespace arrow::flight::sql::odbc
