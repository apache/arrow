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

#include "parquet/row_selection.h"

#include <algorithm>
#include <limits>
#include <utility>

#include "parquet/exception.h"
#include "parquet/page_index.h"
#include "parquet/row_selection_internal.h"

namespace parquet {

void RowSelection::Append(RowSelector run) {
  if (run.row_count == 0) return;
  if (!selectors_.empty() && selectors_.back().skip == run.skip) {
    selectors_.back().row_count += run.row_count;
  } else {
    selectors_.push_back(run);
  }
}

RowSelection::RowSelection(const std::vector<RowSelector>& selectors) {
  int64_t total = 0;
  for (auto run : selectors) {
    if (run.row_count < 0 ||
        run.row_count > std::numeric_limits<int64_t>::max() - total) {
      throw ParquetException("Invalid row selector count");
    }
    total += run.row_count;
    Append(run);
  }
}

int64_t RowSelection::row_count() const {
  int64_t count = 0;
  for (auto run : selectors_) {
    if (!run.skip) count += run.row_count;
  }
  return count;
}

int64_t RowSelection::total_row_count() const {
  int64_t count = 0;
  for (auto run : selectors_) count += run.row_count;
  return count;
}

RowSelection RowSelection::FromConsecutiveRanges(const std::vector<Range>& ranges,
                                                 int64_t total_rows) {
  if (total_rows < 0) throw ParquetException("Negative row count");
  RowSelection result;
  int64_t position = 0;
  for (const auto& [start, end] : ranges) {
    if (start < 0 || end < start || end > total_rows) {
      throw ParquetException("Row range outside selection bounds");
    }
    if (start == end) continue;
    if (start < position) {
      throw ParquetException("Row ranges must be ordered and disjoint");
    }
    result.Append(RowSelector::Skip(start - position));
    result.Append(RowSelector::Select(end - start));
    position = end;
  }
  result.Append(RowSelector::Skip(total_rows - position));
  return result;
}

namespace {

// Emit original page ordinals in order. ScanRanges can consume them directly
// without materializing the filtered index used by the reader.
template <typename Emit>
void FilterOffsetIndex(std::span<const RowSelector> runs,
                       std::span<const PageLocation> pages, Emit emit) {
  int64_t run_end = 0;
  bool selected = false;
  for (size_t i = 0; i < pages.size(); ++i) {
    const auto& page = pages[i];
    const auto page_end = i + 1 < pages.size() ? pages[i + 1].first_row_index
                                               : std::numeric_limits<int64_t>::max();
    bool keep = selected && page.first_row_index < run_end;
    while (!runs.empty() && run_end < page_end) {
      const auto run = runs.front();
      runs = runs.subspan(1);
      run_end += run.row_count;
      selected = !run.skip;
      keep |= selected;
    }
    if (keep) emit(i);
    if (runs.empty() && run_end <= page_end) break;
  }
}

}  // namespace

internal::FilteredOffsetIndex::FilteredOffsetIndex(
    std::shared_ptr<const OffsetIndex> offset_index, const RowSelection& rows,
    int64_t chunk_start, int64_t num_rows, bool repeated)
    : offset_index_(std::move(offset_index)), num_rows_(num_rows), repeated_(repeated) {
  const auto& pages = offset_index_->page_locations();
  dictionary_range_ = {chunk_start, pages.front().offset - chunk_start};
  FilterOffsetIndex(rows.selectors(), pages,
                    [&](size_t i) { index_map_.push_back(static_cast<int32_t>(i)); });
}

std::vector<::arrow::io::ReadRange> RowSelection::ScanRanges(
    std::span<const PageLocation> pages) const {
  std::vector<::arrow::io::ReadRange> ranges;
  FilterOffsetIndex(selectors(), pages, [&](size_t i) {
    ranges.push_back({pages[i].offset, pages[i].compressed_page_size});
  });
  return ranges;
}

RowSelection RowSelection::Combine(const RowSelection& other, bool intersect) const {
  RowSelection result;
  auto left = selectors();
  auto right = other.selectors();
  int64_t left_used = 0;
  int64_t right_used = 0;
  while (!left.empty() && !right.empty()) {
    const auto a = left.front();
    const auto b = right.front();
    const auto count = std::min(a.row_count - left_used, b.row_count - right_used);
    result.Append({count, intersect ? (a.skip || b.skip) : (a.skip && b.skip)});
    left_used += count;
    right_used += count;
    if (left_used == a.row_count) {
      left = left.subspan(1);
      left_used = 0;
    }
    if (right_used == b.row_count) {
      right = right.subspan(1);
      right_used = 0;
    }
  }
  auto rest = left.empty() ? right : left;
  int64_t used = left.empty() ? right_used : left_used;
  for (const auto run : rest) {
    result.Append({run.row_count - used, run.skip});
    used = 0;
  }
  return result;
}

RowSelection RowSelection::Intersection(const RowSelection& other) const {
  return Combine(other, true);
}

RowSelection RowSelection::Union(const RowSelection& other) const {
  return Combine(other, false);
}

}  // namespace parquet
