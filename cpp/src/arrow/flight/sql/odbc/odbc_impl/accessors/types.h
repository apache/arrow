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

#include <cstddef>
#include <cstdint>
#include <sstream>

#include "arrow/array.h"
#include "arrow/flight/sql/odbc/odbc_impl/diagnostics.h"
#include "arrow/flight/sql/odbc/odbc_impl/exceptions.h"
#include "arrow/flight/sql/odbc/odbc_impl/platform.h"
#include "arrow/flight/sql/odbc/odbc_impl/types.h"

namespace arrow::flight::sql::odbc {

class FlightSqlResultSet;

struct ColumnBinding {
  void* buffer;
  ssize_t* str_len_buffer;
  size_t buffer_length;
  CDataType target_type;
  int precision;
  int scale;

  ColumnBinding() = default;

  ColumnBinding(CDataType target_type, int precision, int scale, void* buffer,
                size_t buffer_length, ssize_t* str_len_buffer)
      : buffer(buffer),
        str_len_buffer(str_len_buffer),
        buffer_length(buffer_length),
        target_type(target_type),
        precision(precision),
        scale(scale) {}
};

/// \brief Accessor interface meant to provide a way of populating data of a
/// single column to buffers bound by `ColumnarResultSet::BindColumn`.
class Accessor {
 public:
  const CDataType target_type_;

  explicit Accessor(CDataType target_type) : target_type_(target_type) {}

  virtual ~Accessor() = default;

  /// \brief Sets the metadata settings that accessors can use to adjust their
  /// behavior as needed. The settings must outlive the accessor.
  void SetMetadataSettings(const MetadataSettings* settings) {
    metadata_settings_ = settings;
  }

  /// \brief Populates next cells
  virtual size_t GetColumnarData(ColumnBinding* binding, int64_t starting_row,
                                 size_t cells, int64_t& value_offset,
                                 bool update_value_offset, Diagnostics& diagnostics,
                                 uint16_t* row_status_array) = 0;

  virtual size_t GetCellLength(ColumnBinding* binding) const = 0;

 protected:
  /// \brief Return metadata settings. If not set, default setting is returned.
  const MetadataSettings& metadata_settings() const {
    static const MetadataSettings kDefaultSettings{};
    return metadata_settings_ ? *metadata_settings_ : kDefaultSettings;
  }

 private:
  const MetadataSettings* metadata_settings_ = nullptr;
};

template <typename ARROW_ARRAY, CDataType TARGET_TYPE, typename DERIVED>
class FlightSqlAccessor : public Accessor {
 public:
  explicit FlightSqlAccessor(Array* array)
      : Accessor(TARGET_TYPE),
        array_(arrow::internal::checked_cast<ARROW_ARRAY*>(array)) {}

  size_t GetColumnarData(ColumnBinding* binding, int64_t starting_row, size_t cells,
                         int64_t& value_offset, bool update_value_offset,
                         Diagnostics& diagnostics, uint16_t* row_status_array) override {
    return static_cast<DERIVED*>(this)->GetColumnarDataImpl(
        binding, starting_row, cells, value_offset, update_value_offset, diagnostics,
        row_status_array);
  }

  size_t GetCellLength(ColumnBinding* binding) const override {
    return static_cast<const DERIVED*>(this)->GetCellLengthImpl(binding);
  }

 protected:
  size_t GetColumnarDataImpl(ColumnBinding* binding, int64_t starting_row, int64_t cells,
                             int64_t& value_offset, bool update_value_offset,
                             Diagnostics& diagnostics, uint16_t* row_status_array) {
    for (int64_t i = 0; i < cells; ++i) {
      int64_t current_arrow_row = starting_row + i;
      if (array_->IsNull(current_arrow_row)) {
        if (binding->str_len_buffer) {
          binding->str_len_buffer[i] = NULL_DATA;
        } else {
          throw NullWithoutIndicatorException();
        }
      } else {
        // TODO: Optimize this by creating different versions of MoveSingleCell
        // depending on if str_len_buffer is null.
        auto row_status = MoveSingleCell(binding, current_arrow_row, i, value_offset,
                                         update_value_offset, diagnostics);
        if (row_status_array) {
          row_status_array[i] = row_status;
        }
      }
    }

    return static_cast<size_t>(cells);
  }

  inline ARROW_ARRAY* GetArray() { return array_; }

 private:
  ARROW_ARRAY* array_;

  RowStatus MoveSingleCell(ColumnBinding* binding, int64_t arrow_row, int64_t i,
                           int64_t& value_offset, bool update_value_offset,
                           Diagnostics& diagnostics) {
    return static_cast<DERIVED*>(this)->MoveSingleCellImpl(
        binding, arrow_row, i, value_offset, update_value_offset, diagnostics);
  }

  RowStatus MoveSingleCellImpl(ColumnBinding* binding, int64_t arrow_row, int64_t i,
                               int64_t& value_offset, bool update_value_offset,
                               Diagnostics& diagnostics) {
    std::stringstream ss;
    ss << "Unknown type conversion from StringArray to target C type " << TARGET_TYPE;
    throw DriverException(ss.str());
  }
};

}  // namespace arrow::flight::sql::odbc
