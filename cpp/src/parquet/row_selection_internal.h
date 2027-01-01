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
#include <functional>
#include <memory>
#include <vector>

#include "parquet/page_index.h"
#include "parquet/row_selection.h"

namespace parquet {

class PageReader;
class ParquetFileReader;
class RowGroupReader;
class ArrowReaderProperties;

namespace internal {

struct RowGroupSelection {
  std::shared_ptr<const RowSelection> rows;
  // Position in scan order, including skipped and repeated groups.
  int64_t first_row = 0;
  int64_t num_selected_rows = 0;
  // Repeated visits have independent rows but share the same physical reader.
  std::shared_ptr<RowGroupReader> reader;

  static void BindReaders(ParquetFileReader* file, const std::vector<int>& row_groups,
                          const std::vector<int>& columns,
                          const ArrowReaderProperties& props,
                          std::vector<RowGroupSelection>* selections);
};

// Keep the original page locations and encryption ordinals. A filtered page
// ends at the next physical page, even when that page has been pruned.
class FilteredOffsetIndex {
 public:
  FilteredOffsetIndex(std::shared_ptr<const OffsetIndex> offset_index,
                      const RowSelection& rows, int64_t chunk_start, int64_t num_rows,
                      bool repeated);

  bool repeated() const { return repeated_; }
  size_t page_count() const { return index_map_.size(); }
  int32_t page_ordinal(size_t i) const { return index_map_[i]; }

  int64_t first_row_index(size_t i) const { return page_location(i).first_row_index; }

  int64_t end_row_exclusive(size_t i) const {
    const auto& pages = offset_index_->page_locations();
    const size_t next = static_cast<size_t>(page_ordinal(i)) + 1;
    return next < pages.size() ? pages[next].first_row_index : num_rows_;
  }

  ::arrow::io::ReadRange dictionary_range() const { return dictionary_range_; }

  ::arrow::io::ReadRange page_range(size_t i) const {
    const auto& location = page_location(i);
    return {location.offset, location.compressed_page_size};
  }

 private:
  const PageLocation& page_location(size_t i) const {
    return offset_index_->page_locations()[page_ordinal(i)];
  }

  std::shared_ptr<const OffsetIndex> offset_index_;
  // Each entry maps a position in the filtered index to an original data page.
  std::vector<int32_t> index_map_;
  ::arrow::io::ReadRange dictionary_range_;
  int64_t num_rows_;
  bool repeated_;
};

// Open a stream bounded to the specified file range, including the page header.
using OpenPageStream =
    std::function<std::shared_ptr<ArrowInputStream>(::arrow::io::ReadRange)>;
void SetFilteredOffsetIndex(PageReader* reader,
                            std::shared_ptr<const FilteredOffsetIndex> index,
                            OpenPageStream open_stream);

}  // namespace internal
}  // namespace parquet
