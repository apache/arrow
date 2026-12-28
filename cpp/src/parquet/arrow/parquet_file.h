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

#include <memory>
#include <string>
#include <string_view>

#include "arrow/extension_type.h"
#include "parquet/platform.h"

namespace parquet::arrow {

/// \brief The extension name for the File extension type.
inline constexpr std::string_view kFileExtensionName = "arrow.parquet.file";

class PARQUET_EXPORT FileArray : public ::arrow::ExtensionArray {
 public:
  using ::arrow::ExtensionArray::ExtensionArray;
};

class PARQUET_EXPORT FileExtensionType : public ::arrow::ExtensionType {
 public:
  std::string extension_name() const override { return std::string(kFileExtensionName); }

  bool ExtensionEquals(const ::arrow::ExtensionType& other) const override;

  ::arrow::Result<std::shared_ptr<::arrow::DataType>> Deserialize(
      std::shared_ptr<::arrow::DataType> storage_type,
      const std::string& serialized_data) const override;

  std::string Serialize() const override;

  std::shared_ptr<::arrow::Array> MakeArray(
      std::shared_ptr<::arrow::ArrayData> data) const override;

  /// \brief Create a Parquet FILE extension type from its Arrow storage struct.
  static ::arrow::Result<std::shared_ptr<FileExtensionType>> Make(
      std::shared_ptr<::arrow::DataType> storage_type);

  static bool IsSupportedStorageType(
      const std::shared_ptr<::arrow::DataType>& storage_type);

  const std::shared_ptr<::arrow::Field>& uri() const { return uri_; }
  const std::shared_ptr<::arrow::Field>& offset() const { return offset_; }
  const std::shared_ptr<::arrow::Field>& size() const { return size_; }
  const std::shared_ptr<::arrow::Field>& content_type() const { return content_type_; }
  const std::shared_ptr<::arrow::Field>& checksum() const { return checksum_; }
  const std::shared_ptr<::arrow::Field>& inline_bytes() const { return inline_bytes_; }

 private:
  explicit FileExtensionType(const std::shared_ptr<::arrow::DataType>& storage_type);

  std::shared_ptr<::arrow::Field> uri_;
  std::shared_ptr<::arrow::Field> offset_;
  std::shared_ptr<::arrow::Field> size_;
  std::shared_ptr<::arrow::Field> content_type_;
  std::shared_ptr<::arrow::Field> checksum_;
  std::shared_ptr<::arrow::Field> inline_bytes_;
};

}  // namespace parquet::arrow
