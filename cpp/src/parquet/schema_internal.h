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

// Non-public schema utilities

#pragma once

#include <memory>
#include <span>
#include <vector>

#include "parquet/platform.h"
#include "parquet/schema.h"
#include "parquet/types.h"

namespace parquet {

namespace format {
class SchemaElement;
}

namespace schema {

// ----------------------------------------------------------------------
// Conversion from Parquet Thrift metadata

PARQUET_EXPORT
std::shared_ptr<SchemaDescriptor> SchemaFromThrift(
    std::span<const format::SchemaElement> schema, int max_depth);

PARQUET_EXPORT
std::unique_ptr<Node> Unflatten(std::span<const format::SchemaElement> schema,
                                int max_depth);

// ----------------------------------------------------------------------
// Conversion to Parquet Thrift metadata

PARQUET_EXPORT
void SchemaToThrift(const GroupNode* schema, std::vector<format::SchemaElement>* out);

PARQUET_EXPORT
bool IsFloatingPointType(const ColumnDescriptor& descr);

inline bool CanComputeMinMax(const ColumnDescriptor& descr) {
  if (descr.column_order().get_order() == ColumnOrder::UNDEFINED) {
    // The writer defaults to TYPE_DEFINED_ORDER for schemas without column_orders.
    // Only legacy min/max require signed comparison.
    return descr.sort_order() != SortOrder::UNKNOWN;
  }
  return descr.can_use_min_max();
}

}  // namespace schema
}  // namespace parquet
