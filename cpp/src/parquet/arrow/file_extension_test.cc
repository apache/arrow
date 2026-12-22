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

#include <gtest/gtest.h>

#include "arrow/testing/gtest_util.h"
#include "arrow/type.h"
#include "parquet/arrow/file_extension.h"

using arrow::binary;
using arrow::binary_view;
using arrow::field;
using arrow::int32;
using arrow::int64;
using arrow::large_binary;
using arrow::struct_;
using arrow::utf8;

namespace parquet::arrow {

TEST(FileType, ValidStorage) {
  auto storage = struct_({field("size", int64()), field("offset", int64()),
                          field("uri", utf8()), field("inline", binary()),
                          field("checksum", utf8()), field("content_type", utf8())});
  ASSERT_OK_AND_ASSIGN(auto type, FileExtensionType::Make(storage));
  ASSERT_EQ(type->size(), storage->field(0));
  ASSERT_EQ(type->offset(), storage->field(1));
  ASSERT_EQ(type->uri(), storage->field(2));
  ASSERT_EQ(type->inline_bytes(), storage->field(3));
  ASSERT_EQ(type->checksum(), storage->field(4));
  ASSERT_EQ(type->content_type(), storage->field(5));

  // A registered prototype can deserialize a subset of its optional fields.
  auto subset = struct_({field("uri", utf8())});
  ASSERT_OK_AND_ASSIGN(auto restored, type->Deserialize(subset, ""));
  ASSERT_OK_AND_ASSIGN(auto expected, FileExtensionType::Make(subset));
  ::arrow::AssertTypeEqual(expected, restored);
}

TEST(FileType, InvalidStorage) {
  // FILE storage must be a non-empty struct.
  ASSERT_RAISES(Invalid, FileExtensionType::Make(nullptr));
  ASSERT_RAISES(Invalid, FileExtensionType::Make(utf8()));
  ASSERT_RAISES(Invalid, FileExtensionType::Make(struct_({})));

  // Every FILE storage field must be nullable, including when other fields are valid.
  ASSERT_RAISES(Invalid, FileExtensionType::Make(
                             struct_({field("uri", utf8()),
                                      field("inline", binary(), /*nullable=*/false)})));

  // FILE storage fields must use one of the six recognized names.
  ASSERT_RAISES(Invalid, FileExtensionType::Make(struct_(
                             {field("uri", utf8()), field("unknown", binary())})));
  ASSERT_RAISES(Invalid, FileExtensionType::Make(struct_({field("URI", utf8())})));

  // The uri, content_type, and checksum fields must use a string storage family.
  ASSERT_RAISES(Invalid, FileExtensionType::Make(struct_({field("uri", binary())})));
  ASSERT_RAISES(
      Invalid, FileExtensionType::Make(struct_({field("content_type", large_binary())})));
  ASSERT_RAISES(Invalid,
                FileExtensionType::Make(struct_({field("checksum", binary_view())})));

  // The offset and size fields must use INT64 storage.
  ASSERT_RAISES(Invalid, FileExtensionType::Make(struct_({field("offset", int32())})));
  ASSERT_RAISES(Invalid, FileExtensionType::Make(struct_({field("size", int32())})));

  // The inline field must use a binary storage family.
  ASSERT_RAISES(Invalid, FileExtensionType::Make(struct_({field("inline", utf8())})));

  // FILE storage field names must be unique.
  ASSERT_RAISES(Invalid, FileExtensionType::Make(
                             struct_({field("uri", utf8()), field("uri", utf8())})));
}

}  // namespace parquet::arrow
