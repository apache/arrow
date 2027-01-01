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

#include <limits>
#include <vector>

#include <gtest/gtest.h>

#include "parquet/exception.h"
#include "parquet/page_index.h"
#include "parquet/row_selection.h"

namespace parquet {
namespace {

std::vector<RowSelector> Runs(const RowSelection& selection) {
  return {selection.selectors().begin(), selection.selectors().end()};
}

TEST(RowSelection, NormalizesRuns) {
  RowSelection selection({RowSelector::Skip(0), RowSelector::Select(2),
                          RowSelector::Skip(0), RowSelector::Select(3),
                          RowSelector::Skip(4)});
  EXPECT_EQ(Runs(selection), (std::vector{RowSelector::Select(5), RowSelector::Skip(4)}));
  EXPECT_EQ(selection.row_count(), 5);
  EXPECT_EQ(selection.total_row_count(), 9);
  EXPECT_TRUE(RowSelection{}.selectors().empty());
}

TEST(RowSelection, FromConsecutiveRanges) {
  auto selection =
      RowSelection::FromConsecutiveRanges({{2, 4}, {4, 5}, {6, 6}, {7, 8}}, 10);
  EXPECT_EQ(Runs(selection), (std::vector{RowSelector::Skip(2), RowSelector::Select(3),
                                          RowSelector::Skip(2), RowSelector::Select(1),
                                          RowSelector::Skip(2)}));
  EXPECT_EQ(Runs(RowSelection::FromConsecutiveRanges({}, 7)),
            std::vector{RowSelector::Skip(7)});
  for (const auto& ranges : std::vector<std::vector<RowSelection::Range>>{
           {{2, 1}}, {{-1, 0}}, {{0, 11}}, {{1, 4}, {3, 5}}}) {
    EXPECT_THROW(RowSelection::FromConsecutiveRanges(ranges, 10), ParquetException);
  }
  EXPECT_THROW(RowSelection::FromConsecutiveRanges({}, -1), ParquetException);
}

TEST(RowSelection, ScanRangesReturnsEachSelectedDataPageOnce) {
  const std::vector<PageLocation> pages{
      {100, 25, 0}, {140, 16, 5}, {180, 30, 10}, {240, 12, 15}, {260, 14, 20}};
  auto selection = RowSelection::FromConsecutiveRanges({{1, 2}, {3, 5}, {12, 16}}, 22);
  EXPECT_EQ(selection.ScanRanges(pages),
            (std::vector<::arrow::io::ReadRange>{{100, 25}, {180, 30}, {240, 12}}));
  EXPECT_TRUE(selection.ScanRanges({}).empty());
  EXPECT_TRUE(RowSelection{}.ScanRanges(pages).empty());
  EXPECT_EQ(
      RowSelection({RowSelector::Skip(5), RowSelector::Select(1)}).ScanRanges(pages),
      (std::vector<::arrow::io::ReadRange>{{140, 16}}));
}

TEST(RowSelection, CountBounds) {
  constexpr auto max = std::numeric_limits<int64_t>::max();
  EXPECT_EQ(RowSelection({RowSelector::Select(max)}).row_count(), max);
  EXPECT_THROW(RowSelection({RowSelector::Skip(-1)}), ParquetException);
  EXPECT_THROW(RowSelection({RowSelector::Select(max), RowSelector::Skip(1)}),
               ParquetException);
}

TEST(RowSelection, CombinesOverlappingRunsAndPreservesUnspecifiedSuffix) {
  const auto left = RowSelection::FromConsecutiveRanges({{2, 5}, {7, 9}}, 10);
  const auto right = RowSelection::FromConsecutiveRanges({{3, 6}}, 6);
  const auto intersection = RowSelection::FromConsecutiveRanges({{3, 5}, {7, 9}}, 10);
  const auto combined = RowSelection::FromConsecutiveRanges({{2, 6}, {7, 9}}, 10);
  EXPECT_EQ(Runs(left.Intersection(right)), Runs(intersection));
  EXPECT_EQ(Runs(right.Intersection(left)), Runs(intersection));
  EXPECT_EQ(Runs(left.Union(right)), Runs(combined));
  EXPECT_EQ(Runs(right.Union(left)), Runs(combined));
  EXPECT_EQ(Runs(left.Intersection(RowSelection{})), Runs(left));
}

}  // namespace
}  // namespace parquet
