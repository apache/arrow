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

#include <cstdint>
#include <span>
#include <vector>

#include "arrow/io/interfaces.h"
#include "parquet/platform.h"

namespace parquet {

struct PageLocation;

/// A run of consecutive logical rows in scan order.
struct PARQUET_EXPORT RowSelector {
  int64_t row_count;
  bool skip;

  static RowSelector Skip(int64_t count) { return {count, true}; }
  static RowSelector Select(int64_t count) { return {count, false}; }
  bool operator==(const RowSelector&) const = default;
};

/// \brief EXPERIMENTAL: Runs of rows to skip or select after row-group filtering.
class PARQUET_EXPORT RowSelection {
 public:
  RowSelection() = default;
  /// Empty runs are discarded and adjacent runs of the same kind are combined.
  /// Throws ParquetException for negative counts or an unrepresentable total.
  explicit RowSelection(const std::vector<RowSelector>& selectors);

  struct Range {
    int64_t start;
    int64_t end;  ///< Exclusive.
  };

  /// Construct runs from ordered, disjoint half-open ranges within total_rows.
  static RowSelection FromConsecutiveRanges(const std::vector<Range>& ranges,
                                            int64_t total_rows);

  std::span<const RowSelector> selectors() const { return selectors_; }
  int64_t row_count() const;
  int64_t total_row_count() const;

  /// Return the byte range of each selected data page of one column chunk.
  /// The locations must come from its offset index and the selection must be
  /// relative to that row group. Dictionary pages and I/O coalescing are separate.
  std::vector<::arrow::io::ReadRange> ScanRanges(
      std::span<const PageLocation> pages) const;

  /// Combine decisions where both inputs cover a row, retaining any longer suffix.
  RowSelection Intersection(const RowSelection& other) const;
  RowSelection Union(const RowSelection& other) const;

 private:
  void Append(RowSelector selector);
  RowSelection Combine(const RowSelection& other, bool intersect) const;

  std::vector<RowSelector> selectors_;
};

}  // namespace parquet
