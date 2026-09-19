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

#ifdef _MSC_VER
#  pragma warning(push)
// Disable forcing value to bool warnings
#  pragma warning(disable : 4800)
#endif

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <set>
#include <vector>

#include "arrow/chunked_array.h"
#include "arrow/compute/api.h"
#include "arrow/scalar.h"
#include "arrow/table.h"
#include "arrow/testing/builder.h"
#include "arrow/testing/gtest_util.h"
#include "arrow/testing/random.h"
#include "arrow/util/checked_cast.h"
#include "arrow/util/ubsan.h"

#include "parquet/arrow/reader.h"
#include "parquet/arrow/reader_internal.h"
#include "parquet/arrow/schema.h"
#include "parquet/arrow/test_util.h"
#include "parquet/arrow/writer.h"
#include "parquet/bloom_filter.h"
#include "parquet/bloom_filter_reader.h"
#include "parquet/file_writer.h"
#include "parquet/page_index.h"
#include "parquet/properties.h"
#include "parquet/test_util.h"

using arrow::Array;
using arrow::Buffer;
using arrow::ChunkedArray;
using arrow::default_memory_pool;
using arrow::Result;
using arrow::Status;
using arrow::Table;
using arrow::internal::checked_cast;
using arrow::io::BufferReader;

using ParquetType = parquet::Type;

using parquet::arrow::FromParquetSchema;
using parquet::schema::GroupNode;
using parquet::schema::NodePtr;
using parquet::schema::PrimitiveNode;

namespace parquet::arrow {

namespace {

struct ColumnIndexObject {
  std::vector<bool> null_pages;
  std::vector<std::string> min_values;
  std::vector<std::string> max_values;
  BoundaryOrder::type boundary_order = BoundaryOrder::Unordered;
  std::vector<int64_t> null_counts;
  std::vector<int64_t> nan_counts;

  ColumnIndexObject() = default;

  ColumnIndexObject(const std::vector<bool>& null_pages,
                    const std::vector<std::string>& min_values,
                    const std::vector<std::string>& max_values,
                    BoundaryOrder::type boundary_order,
                    const std::vector<int64_t>& null_counts,
                    const std::vector<int64_t>& nan_counts)
      : null_pages(null_pages),
        min_values(min_values),
        max_values(max_values),
        boundary_order(boundary_order),
        null_counts(null_counts),
        nan_counts(nan_counts) {}

  explicit ColumnIndexObject(const ColumnIndex* column_index) {
    if (column_index == nullptr) {
      return;
    }
    null_pages = column_index->null_pages();
    min_values = column_index->encoded_min_values();
    max_values = column_index->encoded_max_values();
    boundary_order = column_index->boundary_order();
    if (column_index->has_null_counts()) {
      null_counts = column_index->null_counts();
    }
    if (auto counts = column_index->nan_counts()) {
      nan_counts.assign(counts->begin(), counts->end());
    }
  }

  bool operator==(const ColumnIndexObject& b) const {
    return null_pages == b.null_pages && min_values == b.min_values &&
           max_values == b.max_values && boundary_order == b.boundary_order &&
           null_counts == b.null_counts && nan_counts == b.nan_counts;
  }
};

auto encode_int64 = [](int64_t value) {
  return std::string(reinterpret_cast<const char*>(&value), sizeof(int64_t));
};

auto encode_double = [](double value) {
  return std::string(reinterpret_cast<const char*>(&value), sizeof(double));
};

}  // namespace

class TestingWithPageIndex {
 public:
  void WriteFile(const std::shared_ptr<WriterProperties>& writer_properties,
                 const std::shared_ptr<::arrow::Table>& table,
                 std::shared_ptr<ArrowWriterProperties> arrow_writer_properties =
                     default_arrow_writer_properties()) {
    // Get schema from table.
    auto schema = table->schema();
    std::shared_ptr<SchemaDescriptor> parquet_schema;
    ASSERT_OK_NO_THROW(ToParquetSchema(schema.get(), *writer_properties,
                                       *arrow_writer_properties, &parquet_schema));
    auto schema_node = std::static_pointer_cast<GroupNode>(parquet_schema->schema_root());

    // Write table to buffer.
    auto sink = CreateOutputStream();
    auto pool = ::arrow::default_memory_pool();
    auto writer = ParquetFileWriter::Open(sink, schema_node, writer_properties);
    std::unique_ptr<FileWriter> arrow_writer;
    ASSERT_OK(FileWriter::Make(pool, std::move(writer), schema, arrow_writer_properties,
                               &arrow_writer));
    ASSERT_OK_NO_THROW(arrow_writer->WriteTable(*table));
    ASSERT_OK_NO_THROW(arrow_writer->Close());
    ASSERT_OK_AND_ASSIGN(buffer_, sink->Finish());
  }

 protected:
  std::shared_ptr<Buffer> buffer_;
};

class ParquetPageIndexRoundTripTest : public ::testing::Test,
                                      public TestingWithPageIndex {
 public:
  void ReadPageIndexes(int expect_num_row_groups, int expect_num_pages,
                       const std::set<int>& expect_columns_without_index = {}) {
    auto read_properties = default_arrow_reader_properties();
    auto reader = ParquetFileReader::Open(std::make_shared<BufferReader>(buffer_));

    auto metadata = reader->metadata();
    ASSERT_EQ(expect_num_row_groups, metadata->num_row_groups());

    auto page_index_reader = reader->GetPageIndexReader();
    ASSERT_NE(page_index_reader, nullptr);

    int64_t offset_lower_bound = 0;
    for (int rg = 0; rg < metadata->num_row_groups(); ++rg) {
      auto row_group_index_reader = page_index_reader->RowGroup(rg);
      ASSERT_NE(row_group_index_reader, nullptr);

      auto row_group_reader = reader->RowGroup(rg);
      ASSERT_NE(row_group_reader, nullptr);

      for (int col = 0; col < metadata->num_columns(); ++col) {
        auto column_index = row_group_index_reader->GetColumnIndex(col);
        column_indexes_.emplace_back(column_index.get());

        bool expect_no_page_index =
            expect_columns_without_index.find(col) != expect_columns_without_index.cend();

        auto offset_index = row_group_index_reader->GetOffsetIndex(col);
        if (expect_no_page_index) {
          ASSERT_EQ(offset_index, nullptr);
        } else {
          CheckOffsetIndex(offset_index.get(), expect_num_pages, &offset_lower_bound);
        }

        // Verify page stats are not written to page header if page index is enabled.
        auto page_reader = row_group_reader->GetColumnPageReader(col);
        ASSERT_NE(page_reader, nullptr);
        std::shared_ptr<Page> page = nullptr;
        while ((page = page_reader->NextPage()) != nullptr) {
          if (page->type() == PageType::DATA_PAGE ||
              page->type() == PageType::DATA_PAGE_V2) {
            ASSERT_EQ(std::static_pointer_cast<DataPage>(page)->statistics().is_set(),
                      expect_no_page_index);
          }
        }
      }
    }
  }

 private:
  void CheckOffsetIndex(const OffsetIndex* offset_index, int expect_num_pages,
                        int64_t* offset_lower_bound_in_out) {
    ASSERT_NE(offset_index, nullptr);
    const auto& locations = offset_index->page_locations();
    ASSERT_EQ(static_cast<size_t>(expect_num_pages), locations.size());
    int64_t prev_first_row_index = -1;
    for (const auto& location : locations) {
      // Make sure first_row_index is in the ascending order within a row group.
      ASSERT_GT(location.first_row_index, prev_first_row_index);
      // Make sure page offset is in the ascending order across the file.
      ASSERT_GE(location.offset, *offset_lower_bound_in_out);
      // Make sure page size is positive.
      ASSERT_GT(location.compressed_page_size, 0);
      prev_first_row_index = location.first_row_index;
      *offset_lower_bound_in_out = location.offset + location.compressed_page_size;
    }
  }

 protected:
  std::vector<ColumnIndexObject> column_indexes_;
};

TEST_F(ParquetPageIndexRoundTripTest, SimpleRoundTrip) {
  auto writer_properties = WriterProperties::Builder()
                               .enable_write_page_index()
                               ->max_row_group_length(4)
                               ->build();
  auto schema = ::arrow::schema({::arrow::field("c0", ::arrow::int64()),
                                 ::arrow::field("c1", ::arrow::utf8()),
                                 ::arrow::field("c2", ::arrow::list(::arrow::int64()))});
  WriteFile(writer_properties, ::arrow::TableFromJSON(schema, {R"([
      [1,     "a",  [1]      ],
      [2,     "b",  [1, 2]   ],
      [3,     "c",  [null]   ],
      [null,  "d",  []       ],
      [5,     null, [3, 3, 3]],
      [6,     "f",  null     ]
    ])"}));

  ReadPageIndexes(/*expect_num_row_groups=*/2, /*expect_num_pages=*/1);

  EXPECT_THAT(
      column_indexes_,
      ::testing::ElementsAre(
          ColumnIndexObject{/*null_pages=*/{false}, /*min_values=*/{encode_int64(1)},
                            /*max_values=*/{encode_int64(3)}, BoundaryOrder::Ascending,
                            /*null_counts=*/{1}, /*nan_counts=*/{}},
          ColumnIndexObject{/*null_pages=*/{false}, /*min_values=*/{"a"},
                            /*max_values=*/{"d"}, BoundaryOrder::Ascending,
                            /*null_counts=*/{0}, /*nan_counts=*/{}},
          ColumnIndexObject{/*null_pages=*/{false}, /*min_values=*/{encode_int64(1)},
                            /*max_values=*/{encode_int64(2)}, BoundaryOrder::Ascending,
                            /*null_counts=*/{2}, /*nan_counts=*/{}},
          ColumnIndexObject{/*null_pages=*/{false}, /*min_values=*/{encode_int64(5)},
                            /*max_values=*/{encode_int64(6)}, BoundaryOrder::Ascending,
                            /*null_counts=*/{0}, /*nan_counts=*/{}},
          ColumnIndexObject{/*null_pages=*/{false}, /*min_values=*/{"f"},
                            /*max_values=*/{"f"}, BoundaryOrder::Ascending,
                            /*null_counts=*/{1}, /*nan_counts=*/{}},
          ColumnIndexObject{/*null_pages=*/{false}, /*min_values=*/{encode_int64(3)},
                            /*max_values=*/{encode_int64(3)}, BoundaryOrder::Ascending,
                            /*null_counts=*/{1}, /*nan_counts=*/{}}));
}

TEST_F(ParquetPageIndexRoundTripTest, SimpleRoundTripWithStatsDisabled) {
  auto writer_properties = WriterProperties::Builder()
                               .enable_write_page_index()
                               ->disable_statistics()
                               ->build();
  auto schema = ::arrow::schema({::arrow::field("c0", ::arrow::int64()),
                                 ::arrow::field("c1", ::arrow::utf8()),
                                 ::arrow::field("c2", ::arrow::list(::arrow::int64()))});
  WriteFile(writer_properties, ::arrow::TableFromJSON(schema, {R"([
      [1,     "a",  [1]      ],
      [2,     "b",  [1, 2]   ],
      [3,     "c",  [null]   ],
      [null,  "d",  []       ],
      [5,     null, [3, 3, 3]],
      [6,     "f",  null     ]
    ])"}));

  ReadPageIndexes(/*expect_num_row_groups=*/1, /*expect_num_pages=*/1);
  for (auto& column_index : column_indexes_) {
    // Means page index is empty.
    EXPECT_EQ(ColumnIndexObject{}, column_index);
  }
}

TEST_F(ParquetPageIndexRoundTripTest, SimpleRoundTripWithColumnStatsDisabled) {
  auto writer_properties = WriterProperties::Builder()
                               .enable_write_page_index()
                               ->disable_statistics("c0")
                               ->max_row_group_length(4)
                               ->build();
  auto schema = ::arrow::schema({::arrow::field("c0", ::arrow::int64()),
                                 ::arrow::field("c1", ::arrow::utf8()),
                                 ::arrow::field("c2", ::arrow::list(::arrow::int64()))});
  WriteFile(writer_properties, ::arrow::TableFromJSON(schema, {R"([
      [1,     "a",  [1]      ],
      [2,     "b",  [1, 2]   ],
      [3,     "c",  [null]   ],
      [null,  "d",  []       ],
      [5,     null, [3, 3, 3]],
      [6,     "f",  null     ]
    ])"}));

  ReadPageIndexes(/*expect_num_row_groups=*/2, /*expect_num_pages=*/1);

  ColumnIndexObject empty_column_index{};
  EXPECT_THAT(
      column_indexes_,
      ::testing::ElementsAre(
          empty_column_index,
          ColumnIndexObject{/*null_pages=*/{false}, /*min_values=*/{"a"},
                            /*max_values=*/{"d"}, BoundaryOrder::Ascending,
                            /*null_counts=*/{0}, /*nan_counts=*/{}},
          ColumnIndexObject{/*null_pages=*/{false}, /*min_values=*/{encode_int64(1)},
                            /*max_values=*/{encode_int64(2)}, BoundaryOrder::Ascending,
                            /*null_counts=*/{2}, /*nan_counts=*/{}},
          empty_column_index,
          ColumnIndexObject{/*null_pages=*/{false}, /*min_values=*/{"f"},
                            /*max_values=*/{"f"}, BoundaryOrder::Ascending,
                            /*null_counts=*/{1}, /*nan_counts=*/{}},
          ColumnIndexObject{/*null_pages=*/{false}, /*min_values=*/{encode_int64(3)},
                            /*max_values=*/{encode_int64(3)}, BoundaryOrder::Ascending,
                            /*null_counts=*/{1}, /*nan_counts=*/{}}));
}

TEST_F(ParquetPageIndexRoundTripTest, DropLargeStats) {
  auto writer_properties = WriterProperties::Builder()
                               .enable_write_page_index()
                               ->max_row_group_length(1) /* write single-row row group */
                               ->max_statistics_size(20) /* drop stats larger than it */
                               ->build();
  auto schema = ::arrow::schema({::arrow::field("c0", ::arrow::utf8())});
  WriteFile(writer_properties, ::arrow::TableFromJSON(schema, {R"([
      ["short_string"],
      ["very_large_string_to_drop_stats"]
    ])"}));

  ReadPageIndexes(/*expect_num_row_groups=*/2, /*expect_num_pages=*/1);

  EXPECT_THAT(
      column_indexes_,
      ::testing::ElementsAre(
          ColumnIndexObject{/*null_pages=*/{false}, /*min_values=*/{"short_string"},
                            /*max_values=*/{"short_string"}, BoundaryOrder::Ascending,
                            /*null_counts=*/{0}, /*nan_counts=*/{}},
          ColumnIndexObject{}));
}

TEST_F(ParquetPageIndexRoundTripTest, MultiplePages) {
  auto writer_properties = WriterProperties::Builder()
                               .enable_write_page_index()
                               ->data_pagesize(1) /* write multiple pages */
                               ->build();
  auto schema = ::arrow::schema(
      {::arrow::field("c0", ::arrow::int64()), ::arrow::field("c1", ::arrow::utf8())});
  WriteFile(
      writer_properties,
      ::arrow::TableFromJSON(
          schema, {R"([[1, "a"], [2, "b"]])", R"([[3, "c"], [4, "d"]])",
                   R"([[null, null], [6, "f"]])", R"([[null, null], [null, null]])"}));

  ReadPageIndexes(/*expect_num_row_groups=*/1, /*expect_num_pages=*/4);

  EXPECT_THAT(
      column_indexes_,
      ::testing::ElementsAre(
          ColumnIndexObject{
              /*null_pages=*/{false, false, false, true},
              /*min_values=*/{encode_int64(1), encode_int64(3), encode_int64(6), ""},
              /*max_values=*/{encode_int64(2), encode_int64(4), encode_int64(6), ""},
              BoundaryOrder::Ascending,
              /*null_counts=*/{0, 0, 1, 2},
              /*nan_counts=*/{}},
          ColumnIndexObject{/*null_pages=*/{false, false, false, true},
                            /*min_values=*/{"a", "c", "f", ""},
                            /*max_values=*/{"b", "d", "f", ""}, BoundaryOrder::Ascending,
                            /*null_counts=*/{0, 0, 1, 2}, /*nan_counts=*/{}}));
}

class FloatingPointPageIndexRoundTripTest
    : public ParquetPageIndexRoundTripTest,
      public ::testing::WithParamInterface<ColumnOrder::type> {};

TEST_P(FloatingPointPageIndexRoundTripTest, DoubleWithNaNs) {
  auto writer_properties = WriterProperties::Builder()
                               .enable_write_page_index()
                               ->max_row_group_length(3) /* 3 rows per row group */
                               ->build();
  auto arrow_writer_properties =
      ArrowWriterProperties::Builder().floating_point_column_order(GetParam())->build();

  // Create table to write with NaNs.
  auto vectors = std::vector<std::shared_ptr<Array>>(4);
  ::arrow::ArrayFromVector<::arrow::DoubleType>({1.0, NAN, 0.1}, &vectors[0]);
  ::arrow::ArrayFromVector<::arrow::DoubleType>({+0.0, NAN, +0.0}, &vectors[1]);
  ::arrow::ArrayFromVector<::arrow::DoubleType>({-0.0, NAN, -0.0}, &vectors[2]);
  ::arrow::ArrayFromVector<::arrow::DoubleType>({NAN, NAN, NAN}, &vectors[3]);
  ASSERT_OK_AND_ASSIGN(auto chunked_array,
                       arrow::ChunkedArray::Make(vectors, ::arrow::float64()));

  auto schema = ::arrow::schema({::arrow::field("c0", ::arrow::float64())});
  auto table = Table::Make(schema, {chunked_array});
  WriteFile(writer_properties, table, arrow_writer_properties);

  ReadPageIndexes(/*expect_num_row_groups=*/4, /*expect_num_pages=*/1);

  const bool type_defined = GetParam() == ColumnOrder::TYPE_DEFINED_ORDER;
  const auto min_positive_zero_page = encode_double(type_defined ? -0.0 : +0.0);
  const auto max_negative_zero_page = encode_double(type_defined ? +0.0 : -0.0);
  const auto all_nan_page = type_defined
                                ? ColumnIndexObject{}
                                : ColumnIndexObject{/*null_pages=*/{false},
                                                    /*min_values=*/{encode_double(NAN)},
                                                    /*max_values=*/{encode_double(NAN)},
                                                    BoundaryOrder::Ascending,
                                                    /*null_counts=*/{0},
                                                    /*nan_counts=*/{3}};

  EXPECT_THAT(
      column_indexes_,
      ::testing::ElementsAre(
          ColumnIndexObject{/*null_pages=*/{false},
                            /*min_values=*/{encode_double(0.1)},
                            /*max_values=*/{encode_double(1.0)}, BoundaryOrder::Ascending,
                            /*null_counts=*/{0}, /*nan_counts=*/{1}},
          ColumnIndexObject{/*null_pages=*/{false},
                            /*min_values=*/{min_positive_zero_page},
                            /*max_values=*/{encode_double(+0.0)},
                            BoundaryOrder::Ascending,
                            /*null_counts=*/{0}, /*nan_counts=*/{1}},
          ColumnIndexObject{/*null_pages=*/{false},
                            /*min_values=*/{encode_double(-0.0)},
                            /*max_values=*/{max_negative_zero_page},
                            BoundaryOrder::Ascending,
                            /*null_counts=*/{0}, /*nan_counts=*/{1}},
          all_nan_page));
}

INSTANTIATE_TEST_SUITE_P(FloatingPointOrders, FloatingPointPageIndexRoundTripTest,
                         ::testing::Values(ColumnOrder::TYPE_DEFINED_ORDER,
                                           ColumnOrder::IEEE_754_TOTAL_ORDER),
                         [](const ::testing::TestParamInfo<ColumnOrder::type>& info) {
                           return ColumnOrderToString(info.param);
                         });

TEST_F(ParquetPageIndexRoundTripTest, EnablePerColumn) {
  auto schema = ::arrow::schema({::arrow::field("c0", ::arrow::int64()),
                                 ::arrow::field("c1", ::arrow::int64()),
                                 ::arrow::field("c2", ::arrow::int64())});
  auto writer_properties =
      WriterProperties::Builder()
          .enable_write_page_index()       /* enable by default */
          ->enable_write_page_index("c0")  /* enable c0 explicitly */
          ->disable_write_page_index("c1") /* disable c1 explicitly */
          ->build();
  WriteFile(writer_properties, ::arrow::TableFromJSON(schema, {R"([[0,  1,  2]])"}));

  ReadPageIndexes(/*expect_num_row_groups=*/1, /*expect_num_pages=*/1,
                  /*expect_columns_without_index=*/{1});

  EXPECT_THAT(
      column_indexes_,
      ::testing::ElementsAre(
          ColumnIndexObject{/*null_pages=*/{false}, /*min_values=*/{encode_int64(0)},
                            /*max_values=*/{encode_int64(0)}, BoundaryOrder::Ascending,
                            /*null_counts=*/{0}, /*nan_counts=*/{}},
          ColumnIndexObject{/* page index of c1 is disabled */},
          ColumnIndexObject{/*null_pages=*/{false}, /*min_values=*/{encode_int64(2)},
                            /*max_values=*/{encode_int64(2)}, BoundaryOrder::Ascending,
                            /*null_counts=*/{0}, /*nan_counts=*/{}}));
}

class ParquetBloomFilterRoundTripTest : public ::testing::Test,
                                        public TestingWithPageIndex {
 public:
  void ReadBloomFilters(int expect_num_row_groups,
                        const std::set<int>& expect_columns_without_bloom_filter = {}) {
    auto reader = ParquetFileReader::Open(std::make_shared<BufferReader>(buffer_));
    auto metadata = reader->metadata();
    auto& bloom_filter_reader = reader->GetBloomFilterReader();
    ASSERT_EQ(expect_num_row_groups, metadata->num_row_groups());

    for (int rg = 0; rg < metadata->num_row_groups(); ++rg) {
      auto row_group_reader = bloom_filter_reader.RowGroup(rg);
      ASSERT_NE(row_group_reader, nullptr);

      for (int col = 0; col < metadata->num_columns(); ++col) {
        if (expect_columns_without_bloom_filter.find(col) !=
            expect_columns_without_bloom_filter.cend()) {
          ASSERT_EQ(row_group_reader->GetColumnBloomFilter(col), nullptr);
        } else {
          bloom_filters_.push_back(row_group_reader->GetColumnBloomFilter(col));
          ASSERT_NE(bloom_filters_.back(), nullptr);
        }
      }
    }
  }

  template <typename ArrowType>
  void VerifyBloomFilterContains(const BloomFilter& bloom_filter,
                                 const ::arrow::ChunkedArray& chunked_array) {
    for (auto value : ::arrow::stl::Iterate<ArrowType>(chunked_array)) {
      if (value == std::nullopt) {
        continue;
      }
      EXPECT_TRUE(bloom_filter.FindHash(bloom_filter.Hash(value.value())));
    }
  }

  template <typename ArrowType>
  void VerifyBloomFilterNotContains(const BloomFilter& bloom_filter,
                                    const ::arrow::ChunkedArray& chunked_array) {
    for (auto value : ::arrow::stl::Iterate<ArrowType>(chunked_array)) {
      if (value == std::nullopt) {
        continue;
      }
      EXPECT_FALSE(bloom_filter.FindHash(bloom_filter.Hash(value.value())));
    }
  }

  template <typename ArrowType>
  void VerifyBloomFilterAcrossRowGroups(const std::shared_ptr<ChunkedArray>& column,
                                        int num_row_groups,
                                        const std::vector<int64_t>& row_group_row_counts,
                                        int num_bf_columns, int col_idx) {
    int64_t current_row_offset = 0;
    for (int rg = 0; rg < num_row_groups; ++rg) {
      int bf_idx = rg * num_bf_columns + col_idx;
      auto col_slice = column->Slice(current_row_offset, row_group_row_counts[rg]);

      // Verify this bloom filter contains values from this row group
      VerifyBloomFilterContains<ArrowType>(*bloom_filters_[bf_idx], *col_slice);

      // Verify other row groups' bloom filters don't contain these values
      for (int other_rg = 0; other_rg < num_row_groups; ++other_rg) {
        if (other_rg != rg) {
          int other_bf_idx = other_rg * num_bf_columns + col_idx;
          VerifyBloomFilterNotContains<ArrowType>(*bloom_filters_[other_bf_idx],
                                                  *col_slice);
        }
      }
      current_row_offset += row_group_row_counts[rg];
    }
  }

 protected:
  // Bloom filters for each column in each row group.
  std::vector<std::unique_ptr<BloomFilter>> bloom_filters_;
};

TEST_F(ParquetBloomFilterRoundTripTest, SimpleRoundTrip) {
  const std::vector<std::string> json_contents = {
      R"([[1,"a"],[2,"b"],[3,"c"],[null,"d"],[5,null],[6,"f"]])"};

  BloomFilterOptions options{10, 0.05};
  auto writer_properties = WriterProperties::Builder()
                               .enable_bloom_filter("c0", options)
                               ->enable_bloom_filter("c1", options)
                               ->max_row_group_length(4)
                               ->build();

  constexpr int kNumRowGroups = 2;
  constexpr int kNumBFColumns = 2;
  const std::vector<int64_t> kRowGroupRowCount{4, 2};

  struct TestCase {
    std::shared_ptr<::arrow::DataType> arrow_type;
    bool use_dictionary_encoding;
    std::function<void(ParquetBloomFilterRoundTripTest*,
                       const std::shared_ptr<ChunkedArray>&, const std::vector<int64_t>&)>
        verify_func;
  };
  std::vector<TestCase> test_cases;

  // Test each string type with and without dictionary encoding
  for (bool use_dict : {false, true}) {
    test_cases.push_back(
        {::arrow::utf8(), use_dict, [&](auto* test, auto& col, auto& counts) {
           test->template VerifyBloomFilterAcrossRowGroups<::arrow::StringType>(
               col, kNumRowGroups, kRowGroupRowCount, kNumBFColumns, /*col_idx=*/1);
         }});
    test_cases.push_back(
        {::arrow::large_utf8(), use_dict, [&](auto* test, auto& col, auto& counts) {
           test->template VerifyBloomFilterAcrossRowGroups<::arrow::LargeStringType>(
               col, kNumRowGroups, kRowGroupRowCount, kNumBFColumns, /*col_idx=*/1);
         }});
    test_cases.push_back(
        {::arrow::utf8_view(), use_dict, [&](auto* test, auto& col, auto& counts) {
           test->template VerifyBloomFilterAcrossRowGroups<::arrow::StringViewType>(
               col, kNumRowGroups, kRowGroupRowCount, kNumBFColumns, /*col_idx=*/1);
         }});
    test_cases.push_back(
        {::arrow::fixed_size_binary(1), use_dict,
         [&](auto* test, auto& col, auto& counts) {
           test->template VerifyBloomFilterAcrossRowGroups<::arrow::FixedSizeBinaryType>(
               col, kNumRowGroups, kRowGroupRowCount, kNumBFColumns, /*col_idx=*/1);
         }});
  }

  for (const auto& test_case : test_cases) {
    bloom_filters_.clear();

    auto schema = ::arrow::schema({::arrow::field("c0", ::arrow::int64()),
                                   ::arrow::field("c1", test_case.arrow_type)});
    std::shared_ptr<Table> table;

    if (test_case.use_dictionary_encoding) {
      // Write dictionary-encoded data
      auto dict_schema = ::arrow::schema(
          {::arrow::field("c0", ::arrow::dictionary(::arrow::int64(), ::arrow::int64())),
           ::arrow::field("c1", ::arrow::dictionary(::arrow::int64(), ::arrow::utf8()))});
      table = ::arrow::TableFromJSON(dict_schema, json_contents);
      WriteFile(writer_properties, table);
      // Verify against non-dictionary-encoded data
      table = ::arrow::TableFromJSON(schema, json_contents);
    } else {
      // Both write and verify use the same non-dictionary schema
      table = ::arrow::TableFromJSON(schema, json_contents);
      WriteFile(writer_properties, table);
    }

    ReadBloomFilters(kNumRowGroups);
    ASSERT_EQ(kNumRowGroups * kNumBFColumns, bloom_filters_.size());

    VerifyBloomFilterAcrossRowGroups<::arrow::Int64Type>(table->column(0), kNumRowGroups,
                                                         kRowGroupRowCount, kNumBFColumns,
                                                         /*col_idx=*/0);
    test_case.verify_func(this, table->column(1), kRowGroupRowCount);
  }
}

TEST_F(ParquetBloomFilterRoundTripTest, SimpleRoundTripWithOneFilter) {
  auto schema = ::arrow::schema(
      {::arrow::field("c0", ::arrow::utf8()), ::arrow::field("c1", ::arrow::int64())});
  BloomFilterOptions options{10, 0.05};
  auto writer_properties = WriterProperties::Builder()
                               .disable_bloom_filter("c0")
                               ->enable_bloom_filter("c1", options)
                               ->max_row_group_length(4)
                               ->build();
  auto table = ::arrow::TableFromJSON(
      schema, {R"([["a",1],["b",2],["c",3],["d",null],[null,5],["f",6]])"});
  WriteFile(writer_properties, table);

  constexpr int kNumRowGroups = 2;
  constexpr int kNumBFColumns = 1;
  const std::vector<int64_t> kRowGroupRowCount{4, 2};

  ReadBloomFilters(kNumRowGroups,
                   /*expect_columns_without_bloom_filter=*/{0});
  ASSERT_EQ(kNumRowGroups * kNumBFColumns, bloom_filters_.size());

  // Only verify c1 since c0 doesn't have bloom filter
  VerifyBloomFilterAcrossRowGroups<::arrow::Int64Type>(table->column(1), kNumRowGroups,
                                                       kRowGroupRowCount, kNumBFColumns,
                                                       /*col_idx=*/0);
}

TEST_F(ParquetBloomFilterRoundTripTest, ThrowForBoolean) {
  BloomFilterOptions options{10, 0.05};
  auto writer_properties = WriterProperties::Builder()
                               .enable_bloom_filter("boolean_col", options)
                               ->max_row_group_length(4)
                               ->build();

  auto arrow_writer_properties = default_arrow_writer_properties();
  std::shared_ptr<SchemaDescriptor> parquet_schema;
  auto schema = ::arrow::schema({::arrow::field("boolean_col", ::arrow::boolean())});
  ASSERT_OK_NO_THROW(ToParquetSchema(schema.get(), *writer_properties,
                                     *arrow_writer_properties, &parquet_schema));
  auto schema_node = std::static_pointer_cast<GroupNode>(parquet_schema->schema_root());

  // Create parquet writer of boolean type.
  auto sink = CreateOutputStream();
  auto pool = ::arrow::default_memory_pool();
  auto writer = ParquetFileWriter::Open(sink, schema_node, writer_properties);
  std::unique_ptr<FileWriter> arrow_writer;
  ASSERT_OK(FileWriter::Make(pool, std::move(writer), schema, arrow_writer_properties,
                             &arrow_writer));

  // Write boolean values should fail if bloom filter is enabled.
  auto table = ::arrow::TableFromJSON(schema, {R"([[true],[null],[false]])"});
  auto status = arrow_writer->WriteTable(*table);
  EXPECT_TRUE(status.IsIOError());
  EXPECT_THAT(status.message(),
              ::testing::HasSubstr("BloomFilterBuilder does not support boolean type"));
}

TEST(ParquetPageIndex, FloatingPointOrdersInterop) {
  auto reader = ParquetFileReader::OpenFile(
      test::get_data_file("floating_orders_nan_count.parquet"));
  auto metadata = reader->metadata();
  ASSERT_EQ(6, metadata->num_columns());
  ASSERT_EQ(5, metadata->num_row_groups());

  for (int column = 0; column < metadata->num_columns(); ++column) {
    const auto expected_order = column % 2 == 0 ? ColumnOrder::IEEE_754_TOTAL_ORDER
                                                : ColumnOrder::TYPE_DEFINED_ORDER;
    ASSERT_EQ(expected_order,
              metadata->schema()->Column(column)->column_order().get_order());
  }

  constexpr int kAllNaNRowGroup = 2;
  constexpr int64_t kNaNCount = 10;
  // FLOAT, DOUBLE, and FLOAT16 -qNaN and +qNaN bounds.
  const std::array<uint64_t, 3> expected_min_bits{0xffffffff, 0xffffffffffffffff, 0xffff};
  const std::array<uint64_t, 3> expected_max_bits{0x7fffffff, 0x7fffffffffffffff, 0x7fff};
  auto scalar_bits = [](const ::arrow::Scalar& scalar) -> uint64_t {
    switch (scalar.type->id()) {
      case ::arrow::Type::FLOAT:
        return ::arrow::util::SafeCopy<uint32_t>(
            static_cast<const ::arrow::FloatScalar&>(scalar).value);
      case ::arrow::Type::DOUBLE:
        return ::arrow::util::SafeCopy<uint64_t>(
            static_cast<const ::arrow::DoubleScalar&>(scalar).value);
      case ::arrow::Type::HALF_FLOAT:
        return static_cast<const ::arrow::HalfFloatScalar&>(scalar).value;
      default:
        throw ParquetException("Unexpected floating-point scalar type");
    }
  };
  auto page_index_reader = reader->GetPageIndexReader();
  ASSERT_NE(nullptr, page_index_reader);
  auto row_group_index = page_index_reader->RowGroup(kAllNaNRowGroup);
  ASSERT_NE(nullptr, row_group_index);
  auto row_group = metadata->RowGroup(kAllNaNRowGroup);
  for (int column = 0; column < metadata->num_columns(); ++column) {
    SCOPED_TRACE(::testing::Message() << "column=" << column);
    auto statistics = row_group->ColumnChunk(column)->statistics();
    ASSERT_NE(nullptr, statistics);
    ASSERT_EQ(kNaNCount, statistics->nan_count());
    if (column % 2 != 0) {
      ASSERT_FALSE(statistics->HasMinMax());
      ASSERT_EQ(nullptr, row_group_index->GetColumnIndex(column));
      continue;
    }
    ASSERT_TRUE(statistics->HasMinMax());
    auto column_index = row_group_index->GetColumnIndex(column);
    ASSERT_NE(nullptr, column_index);
    auto nan_counts = column_index->nan_counts();
    ASSERT_TRUE(nan_counts.has_value());
    ASSERT_EQ(1U, nan_counts->size());
    EXPECT_EQ(kNaNCount, (*nan_counts)[0]);

    std::shared_ptr<::arrow::Scalar> min;
    std::shared_ptr<::arrow::Scalar> max;
    ASSERT_OK(StatisticsAsScalars(*statistics, &min, &max));
    ASSERT_EQ(expected_min_bits[column / 2], scalar_bits(*min));
    ASSERT_EQ(expected_max_bits[column / 2], scalar_bits(*max));
  }
}

}  // namespace parquet::arrow
