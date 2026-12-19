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

#include <vector>

#include "gtest/gtest.h"

#include "arrow/array.h"
#include "arrow/array/builder_binary.h"
#include "arrow/array/builder_primitive.h"
#include "arrow/array/builder_time.h"
#include "arrow/compute/api.h"
#include "arrow/table.h"
#include "arrow/testing/gtest_util.h"

#include "parquet/api/reader.h"
#include "parquet/api/writer.h"

#include "parquet/arrow/reader.h"
#include "parquet/arrow/schema.h"
#include "parquet/arrow/writer.h"
#include "parquet/file_writer.h"
#include "parquet/page_index.h"
#include "parquet/test_util.h"

using arrow::ArrayFromJSON;
using arrow::Buffer;
using arrow::default_memory_pool;
using arrow::ResizableBuffer;
using arrow::Table;

using arrow::io::BufferReader;

namespace parquet::arrow {

struct GeospatialStatisticsTestParam {
  ParquetDataPageVersion page_version;
  bool dictionary_enabled;
  bool page_index_enabled;
  bool statistics_enabled;
};

// Define a custom print since the default Googletest print trips Valgrind
void PrintTo(const GeospatialStatisticsTestParam& param, std::ostream* os) {
  (*os) << "GeospatialStatisticsTestParam{page_version="
        << (param.page_version == ParquetDataPageVersion::V1 ? "V1" : "V2")
        << ", dictionary_enabled=" << param.dictionary_enabled
        << ", page_index_enabled=" << param.page_index_enabled
        << ", statistics_enabled=" << param.statistics_enabled << "}";
}

class GeospatialStatisticsTest
    : public ::testing::TestWithParam<GeospatialStatisticsTestParam> {};

// GH-46205
TEST_P(GeospatialStatisticsTest, NullCounts) {
  const auto& param = GetParam();
  ::arrow::BinaryBuilder builder;
  const auto point = test::MakeWKBPoint({1, 2}, /*has_z=*/false, /*has_m=*/false);
  // Three row groups: no nulls, mixed values, and all nulls, with two pages each.
  for (int i = 0; i < 12; ++i) {
    if (i >= 8 || i == 4 || i == 6) {
      ASSERT_OK(builder.AppendNull());
    } else {
      ASSERT_OK(builder.Append(point));
    }
  }
  ASSERT_OK_AND_ASSIGN(auto storage, builder.Finish());
  const auto geometry = test::geoarrow_wkb_lonlat();
  const auto geography =
      test::geoarrow_wkb(R"({"crs": "OGC:CRS84", "edges": "spherical"})");
  auto table = Table::Make(::arrow::schema({::arrow::field("geometry", geometry),
                                            ::arrow::field("geography", geography)}),
                           {::arrow::ExtensionType::WrapArray(geometry, storage),
                            ::arrow::ExtensionType::WrapArray(geography, storage)});
  ASSERT_OK(table->ValidateFull());

  WriterProperties::Builder properties;
  properties.data_page_version(param.page_version)
      ->max_rows_per_page(2)
      ->write_batch_size(2);
  if (!param.dictionary_enabled) properties.disable_dictionary();
  if (param.page_index_enabled) {
    properties.enable_write_page_index();
  } else {
    properties.disable_write_page_index();
  }
  if (!param.statistics_enabled) properties.disable_statistics();
  ASSERT_OK_AND_ASSIGN(auto sink, ::arrow::io::BufferOutputStream::Create());
  ASSERT_OK(WriteTable(*table, default_memory_pool(), sink, /*chunk_size=*/4,
                       properties.build()));
  ASSERT_OK_AND_ASSIGN(auto buffer, sink->Finish());
  auto reader = ParquetFileReader::Open(std::make_shared<BufferReader>(buffer));
  auto metadata = reader->metadata();
  ASSERT_TRUE(metadata->schema()->Column(0)->logical_type()->is_geometry());
  ASSERT_TRUE(metadata->schema()->Column(1)->logical_type()->is_geography());
  ASSERT_EQ(metadata->num_row_groups(), 3);
  for (int row_group = 0; row_group < 3; ++row_group) {
    for (int column = 0; column < 2; ++column) {
      ARROW_SCOPED_TRACE("row_group = ", row_group, ", column = ", column);
      auto chunk = metadata->RowGroup(row_group)->ColumnChunk(column);
      ASSERT_EQ(chunk->is_stats_set(), param.statistics_enabled);
      if (param.statistics_enabled) {
        auto stats = chunk->statistics();
        ASSERT_NE(stats, nullptr);
        ASSERT_TRUE(stats->HasNullCount());
        EXPECT_EQ(stats->null_count(), row_group * 2);
        EXPECT_EQ(stats->num_values(), 4 - row_group * 2);
        EXPECT_FALSE(stats->HasMinMax());
        auto encoded = chunk->encoded_statistics();
        ASSERT_NE(encoded, nullptr);
        EXPECT_FALSE(encoded->has_min);
        EXPECT_FALSE(encoded->has_max);
      }

      auto pages = reader->RowGroup(row_group)->GetColumnPageReader(column);
      int num_pages = 0;
      while (auto page = pages->NextPage()) {
        if (page->type() == PageType::DICTIONARY_PAGE) continue;
        auto data_page = std::static_pointer_cast<DataPage>(page);
        EXPECT_EQ(data_page->num_values(), 2);
        const auto& stats = data_page->statistics();
        EXPECT_EQ(stats.has_null_count,
                  param.statistics_enabled && !param.page_index_enabled);
        if (stats.has_null_count) {
          EXPECT_EQ(stats.null_count, row_group);
        }
        EXPECT_FALSE(stats.has_min);
        EXPECT_FALSE(stats.has_max);
        ++num_pages;
      }
      EXPECT_EQ(num_pages, 2);

      // Non-null pages without min/max cannot be represented in a column index.
      const bool has_column_index =
          param.page_index_enabled && param.statistics_enabled && row_group == 2;
      EXPECT_EQ(chunk->GetColumnIndexLocation().has_value(), has_column_index);
      EXPECT_EQ(chunk->GetOffsetIndexLocation().has_value(), param.page_index_enabled);
      if (has_column_index) {
        auto index =
            reader->GetPageIndexReader()->RowGroup(row_group)->GetColumnIndex(column);
        ASSERT_NE(index, nullptr);
        EXPECT_EQ(index->null_pages(), std::vector<bool>({true, true}));
        ASSERT_TRUE(index->has_null_counts());
        EXPECT_EQ(index->null_counts(), std::vector<int64_t>({2, 2}));
      }
    }
  }
}

std::vector<GeospatialStatisticsTestParam> GeospatialStatisticsTestParams() {
  std::vector<GeospatialStatisticsTestParam> params;
  for (auto page_version : {ParquetDataPageVersion::V1, ParquetDataPageVersion::V2}) {
    for (bool dictionary_enabled : {false, true}) {
      for (bool page_index_enabled : {false, true}) {
        for (bool statistics_enabled : {false, true}) {
          params.push_back({.page_version = page_version,
                            .dictionary_enabled = dictionary_enabled,
                            .page_index_enabled = page_index_enabled,
                            .statistics_enabled = statistics_enabled});
        }
      }
    }
  }
  return params;
}

INSTANTIATE_TEST_SUITE_P(Geospatial, GeospatialStatisticsTest,
                         ::testing::ValuesIn(GeospatialStatisticsTestParams()));

struct StatisticsTestParam {
  std::shared_ptr<::arrow::Table> table;
  int expected_null_count;
  // This is the non-null count and not the num_values in the page headers.
  int expected_value_count;
  std::string expected_min;
  std::string expected_max;
};

// Define a custom print since the default Googletest print trips Valgrind
void PrintTo(const StatisticsTestParam& param, std::ostream* os) {
  (*os) << "StatisticsTestParam{"
        << "table.schema=" << param.table->schema()->ToString()
        << ", expected_null_count=" << param.expected_null_count
        << ", expected_value_count=" << param.expected_value_count
        << ", expected_min=" << param.expected_min
        << ", expected_max=" << param.expected_max << "}";
}

class ParameterizedStatisticsTest : public ::testing::TestWithParam<StatisticsTestParam> {
};

std::string GetManyEmptyLists() {
  std::string many_empty_lists = "[";
  for (int i = 0; i < 2000; ++i) {
    many_empty_lists += "[],";
  }
  many_empty_lists += "[1,2,3,4,5,6,7,8,null]]";
  return many_empty_lists;
}

// PARQUET-2067: Tests that nulls from parent fields are included in null statistics.
TEST_P(ParameterizedStatisticsTest, NoNullCountWrittenForRepeatedFields) {
  std::shared_ptr<::arrow::ResizableBuffer> serialized_data = AllocateBuffer();
  auto out_stream = std::make_shared<::arrow::io::BufferOutputStream>(serialized_data);
  ASSERT_OK_AND_ASSIGN(
      std::unique_ptr<FileWriter> writer,
      FileWriter::Open(*GetParam().table->schema(), default_memory_pool(), out_stream,
                       default_writer_properties(), default_arrow_writer_properties()));
  ASSERT_OK(writer->WriteTable(*GetParam().table, std::numeric_limits<int64_t>::max()));
  ASSERT_OK(writer->Close());
  ASSERT_OK(out_stream->Close());

  auto buffer_reader = std::make_shared<::arrow::io::BufferReader>(serialized_data);
  auto parquet_reader = ParquetFileReader::Open(std::move(buffer_reader));
  std::shared_ptr<FileMetaData> metadata = parquet_reader->metadata();
  std::shared_ptr<Statistics> stats = metadata->RowGroup(0)->ColumnChunk(0)->statistics();
  EXPECT_EQ(stats->null_count(), GetParam().expected_null_count);
  EXPECT_EQ(stats->num_values(), GetParam().expected_value_count);
  ASSERT_TRUE(stats->HasMinMax());
  EXPECT_EQ(stats->EncodeMin(), GetParam().expected_min);
  EXPECT_EQ(stats->EncodeMax(), GetParam().expected_max);
}

INSTANTIATE_TEST_SUITE_P(
    StatsTests, ParameterizedStatisticsTest,
    ::testing::Values(
        StatisticsTestParam{
            /*table=*/Table::Make(::arrow::schema({::arrow::field("a", ::arrow::utf8())}),
                                  {ArrayFromJSON(::arrow::utf8(),
                                                 R"(["1", null, "3"])")}),
            /*expected_null_count=*/1, /* empty list counts as null as well */
            /*expected_value_count=*/2,
            /*expected_min=*/"1",
            /*expected_max=*/"3"},
        StatisticsTestParam{
            /*table=*/Table::Make(
                ::arrow::schema({::arrow::field("a", list(::arrow::utf8()))}),
                {ArrayFromJSON(list(::arrow::utf8()),
                               R"([["1"], [], null, ["1", null, "3"]])")}),
            /*expected_null_count=*/3, /* empty list counts as null as well */
            /*expected_value_count=*/3,
            /*expected_min=*/"1",
            /*expected_max=*/"3"},
        StatisticsTestParam{
            /*table=*/Table::Make(
                ::arrow::schema({::arrow::field("a", ::arrow::int64())}),
                {ArrayFromJSON(::arrow::int64(), R"([1, null, 3, null])")}),
            /*expected_null_count=*/2, /* empty list counts as null as well */
            /*expected_value_count=*/2,
            /*expected_min=*/std::string("\x1\0\0\0\0\0\0\0", 8),
            /*expected_max=*/std::string("\x3\0\0\0\0\0\0\0", 8)},
        StatisticsTestParam{
            /*table=*/Table::Make(
                ::arrow::schema({::arrow::field("a", list(::arrow::utf8()))}),
                {ArrayFromJSON(list(::arrow::utf8()), R"([["1"], [], ["1", "3"]])")}),
            /*expected_null_count=*/1, /* empty list counts as null as well */
            /*expected_value_count=*/3,
            /*expected_min=*/"1",
            /*expected_max=*/"3"},
        StatisticsTestParam{
            /*table=*/Table::Make(
                ::arrow::schema({::arrow::field("a", list(::arrow::int64()))}),
                {ArrayFromJSON(list(::arrow::int64()),
                               R"([[1], [], null, [1, null, 3]])")}),
            /*expected_null_count=*/3, /* empty list counts as null as well */
            /*expected_value_count=*/3,
            /*expected_min=*/std::string("\x1\0\0\0\0\0\0\0", 8),
            /*expected_max=*/std::string("\x3\0\0\0\0\0\0\0", 8)},
        StatisticsTestParam{
            /*table=*/Table::Make(
                ::arrow::schema({::arrow::field("a", list(::arrow::int64()), false)}),
                {ArrayFromJSON(list(::arrow::int64()), GetManyEmptyLists())}),
            /*expected_null_count=*/2001, /* empty list counts as null as well */
            /*expected_value_count=*/8,
            /*expected_min=*/std::string("\x1\0\0\0\0\0\0\0", 8),
            /*expected_max=*/std::string("\x8\0\0\0\0\0\0\0", 8)},
        StatisticsTestParam{
            /*table=*/Table::Make(
                ::arrow::schema({::arrow::field("a", list(dictionary(::arrow::int32(),
                                                                     ::arrow::utf8())))}),
                {ArrayFromJSON(list(dictionary(::arrow::int32(), ::arrow::utf8())),
                               R"([null, ["z", null, "z"], null, null, null])")}),
            /*expected_null_count=*/5,
            /*expected_value_count=*/2,
            /*expected_min=*/"z",
            /*expected_max=*/"z"},
        StatisticsTestParam{
            /*table=*/Table::Make(
                ::arrow::schema({::arrow::field("a", ::arrow::fixed_size_binary(2))}),
                {ArrayFromJSON(::arrow::fixed_size_binary(2), R"(["bb", null, "aa"])")}),
            /*expected_null_count=*/1,
            /*expected_value_count=*/2,
            /*expected_min=*/"aa",
            /*expected_max=*/"bb"}));

TEST(StatisticsTest, FixedWidthLeafUnderListStructNullCount) {
  // Null counts for leaves under list<struct<...>> must include null and empty
  // list entries from the repeated ancestor.
  for (const auto data_page_version :
       {ParquetDataPageVersion::V1, ParquetDataPageVersion::V2}) {
    for (const bool use_dictionary : {false, true}) {
      SCOPED_TRACE(::testing::Message()
                   << "data_page_version=" << static_cast<int>(data_page_version)
                   << ", use_dictionary=" << use_dictionary);

      auto string_type = use_dictionary
                             ? ::arrow::dictionary(::arrow::int32(), ::arrow::utf8())
                             : ::arrow::utf8();
      auto list_type = ::arrow::list(::arrow::struct_(
          {::arrow::field("s", string_type), ::arrow::field("i32", ::arrow::int32())}));
      auto schema = ::arrow::schema({::arrow::field("col", list_type)});
      auto table = ::arrow::TableFromJSON(schema, {R"([
        [[{"s":"a","i32":1}]],
        [null],
        [[]],
        [[{"s":null,"i32":null},{"s":"b","i32":2}]]
      ])"});

      WriterProperties::Builder properties_builder;
      properties_builder.data_page_version(data_page_version);
      if (use_dictionary) {
        properties_builder.enable_dictionary();
      } else {
        properties_builder.disable_dictionary();
      }

      std::shared_ptr<::arrow::ResizableBuffer> serialized_data = AllocateBuffer();
      auto out_stream =
          std::make_shared<::arrow::io::BufferOutputStream>(serialized_data);

      ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileWriter> writer,
                           FileWriter::Open(*schema, default_memory_pool(), out_stream,
                                            properties_builder.build(),
                                            default_arrow_writer_properties()));
      ASSERT_OK(writer->WriteTable(*table));
      ASSERT_OK(writer->Close());
      ASSERT_OK(out_stream->Close());

      auto buffer_reader = std::make_shared<::arrow::io::BufferReader>(serialized_data);
      auto parquet_reader = ParquetFileReader::Open(std::move(buffer_reader));
      auto metadata = parquet_reader->metadata();
      auto row_group = metadata->RowGroup(0);

      ASSERT_EQ(row_group->num_columns(), 2);

      for (int i = 0; i < 2; ++i) {
        auto stats = row_group->ColumnChunk(i)->statistics();
        ASSERT_NE(stats, nullptr);
        EXPECT_EQ(stats->null_count(), 3);
        EXPECT_EQ(stats->num_values(), 2);

        if (data_page_version == ParquetDataPageVersion::V2) {
          auto page_reader = parquet_reader->RowGroup(0)->GetColumnPageReader(i);
          if (use_dictionary) {
            auto dictionary_page = page_reader->NextPage();
            ASSERT_NE(dictionary_page, nullptr);
            ASSERT_EQ(dictionary_page->type(), PageType::DICTIONARY_PAGE);
          }
          auto page = page_reader->NextPage();
          ASSERT_NE(page, nullptr);
          ASSERT_EQ(page->type(), PageType::DATA_PAGE_V2);
          auto data_page = std::static_pointer_cast<DataPageV2>(page);
          EXPECT_EQ(data_page->num_values(), 5);
          EXPECT_EQ(data_page->num_nulls(), 3);
          EXPECT_EQ(page_reader->NextPage(), nullptr);
        }
      }

      ASSERT_OK_AND_ASSIGN(
          auto file_reader,
          FileReader::Make(default_memory_pool(), std::move(parquet_reader),
                           default_arrow_reader_properties()));

      ASSERT_OK_AND_ASSIGN(auto read_table, file_reader->ReadTable());

      if (use_dictionary) {
        auto plain_list_type =
            ::arrow::list(::arrow::struct_({::arrow::field("s", ::arrow::utf8()),
                                            ::arrow::field("i32", ::arrow::int32())}));

        ASSERT_OK_AND_ASSIGN(
            auto read_array,
            ::arrow::compute::Cast(read_table->column(0)->chunk(0), plain_list_type));

        auto expected_array = table->column(0)->chunk(0);

        ASSERT_OK_AND_ASSIGN(auto expected_plain,
                             ::arrow::compute::Cast(expected_array, plain_list_type));

        ASSERT_TRUE(read_array.Equals(expected_plain));
      } else {
        ASSERT_TRUE(read_table->Equals(*table));
      }
    }
  }
}

TEST(StatisticsTest, TruncateOnlyHalfMinMax) {
  // GH-43382: Tests when we only have min or max, the `HasMinMax` should be false.
  std::shared_ptr<::arrow::ResizableBuffer> serialized_data = AllocateBuffer();
  auto out_stream = std::make_shared<::arrow::io::BufferOutputStream>(serialized_data);
  auto schema = ::arrow::schema({::arrow::field("a", ::arrow::utf8())});
  ::parquet::WriterProperties::Builder properties_builder;
  properties_builder.max_statistics_size(2);
  ASSERT_OK_AND_ASSIGN(
      std::unique_ptr<FileWriter> writer,
      FileWriter::Open(*schema, default_memory_pool(), out_stream,
                       properties_builder.build(), default_arrow_writer_properties()));
  auto table = Table::Make(schema, {ArrayFromJSON(::arrow::utf8(), R"(["a", "abc"])")});
  ASSERT_OK(writer->WriteTable(*table, std::numeric_limits<int64_t>::max()));
  ASSERT_OK(writer->Close());
  ASSERT_OK(out_stream->Close());

  auto buffer_reader = std::make_shared<::arrow::io::BufferReader>(serialized_data);
  auto parquet_reader = ParquetFileReader::Open(std::move(buffer_reader));
  std::shared_ptr<FileMetaData> metadata = parquet_reader->metadata();
  std::shared_ptr<Statistics> stats = metadata->RowGroup(0)->ColumnChunk(0)->statistics();
  ASSERT_FALSE(stats->HasMinMax());
}

namespace {
::arrow::Result<std::shared_ptr<::arrow::Array>> StatisticsReadArray(
    std::shared_ptr<::arrow::DataType> data_type, std::shared_ptr<::arrow::Array> array,
    std::shared_ptr<WriterProperties> writer_properties = default_writer_properties(),
    const ArrowReaderProperties& reader_properties = default_arrow_reader_properties()) {
  auto schema = ::arrow::schema({::arrow::field("column", data_type)});
  auto record_batch = ::arrow::RecordBatch::Make(schema, array->length(), {array});
  ARROW_ASSIGN_OR_RAISE(auto sink, ::arrow::io::BufferOutputStream::Create());
  const auto arrow_writer_properties =
      parquet::ArrowWriterProperties::Builder().store_schema()->build();
  ARROW_ASSIGN_OR_RAISE(auto writer,
                        FileWriter::Open(*schema, ::arrow::default_memory_pool(), sink,
                                         writer_properties, arrow_writer_properties));
  ARROW_RETURN_NOT_OK(writer->WriteRecordBatch(*record_batch));
  ARROW_RETURN_NOT_OK(writer->Close());
  ARROW_ASSIGN_OR_RAISE(auto buffer, sink->Finish());

  auto reader =
      ParquetFileReader::Open(std::make_shared<::arrow::io::BufferReader>(buffer));
  ARROW_ASSIGN_OR_RAISE(auto file_reader,
                        FileReader::Make(::arrow::default_memory_pool(),
                                         std::move(reader), reader_properties));
  std::shared_ptr<::arrow::ChunkedArray> chunked_array;
  ARROW_RETURN_NOT_OK(file_reader->ReadColumn(0, &chunked_array));
  return chunked_array->chunk(0);
}

template <typename ArrowType, typename MinMaxType>
void TestStatisticsReadArray(std::shared_ptr<::arrow::DataType> arrow_type) {
  using ArrowArrayType = typename ::arrow::TypeTraits<ArrowType>::ArrayType;
  using ArrowArrayBuilder = typename ::arrow::TypeTraits<ArrowType>::BuilderType;
  using ArrowCType = typename ArrowType::c_type;
  constexpr auto min = std::numeric_limits<ArrowCType>::lowest();
  constexpr auto max = std::numeric_limits<ArrowCType>::max();

  std::unique_ptr<ArrowArrayBuilder> builder;
  if constexpr (::arrow::TypeTraits<ArrowType>::is_parameter_free) {
    builder = std::make_unique<ArrowArrayBuilder>(::arrow::default_memory_pool());
  } else {
    builder =
        std::make_unique<ArrowArrayBuilder>(arrow_type, ::arrow::default_memory_pool());
  }
  ASSERT_OK(builder->Append(max));
  ASSERT_OK(builder->AppendNull());
  ASSERT_OK(builder->Append(min));
  ASSERT_OK(builder->Append(max));
  ASSERT_OK_AND_ASSIGN(auto built_array, builder->Finish());
  ASSERT_OK_AND_ASSIGN(auto read_array,
                       StatisticsReadArray(arrow_type, std::move(built_array)));
  auto typed_read_array = std::static_pointer_cast<ArrowArrayType>(read_array);
  auto statistics = typed_read_array->statistics();
  ASSERT_NE(nullptr, statistics);
  ASSERT_EQ(true, statistics->null_count.has_value());
  ASSERT_EQ(true, std::holds_alternative<int64_t>(statistics->null_count.value()));
  ASSERT_EQ(1, std::get<int64_t>(statistics->null_count.value()));
  ASSERT_EQ(false, statistics->distinct_count.has_value());
  ASSERT_EQ(true, statistics->min.has_value());
  ASSERT_EQ(true, std::holds_alternative<MinMaxType>(*statistics->min));
  ASSERT_EQ(min, std::get<MinMaxType>(*statistics->min));
  ASSERT_EQ(true, statistics->is_min_exact);
  ASSERT_EQ(true, statistics->max.has_value());
  ASSERT_EQ(true, std::holds_alternative<MinMaxType>(*statistics->max));
  ASSERT_EQ(max, std::get<MinMaxType>(*statistics->max));
  ASSERT_EQ(true, statistics->is_min_exact);
}
}  // namespace

TEST(TestStatisticsRead, Boolean) {
  TestStatisticsReadArray<::arrow::BooleanType, bool>(::arrow::boolean());
}

TEST(TestStatisticsRead, Int8) {
  TestStatisticsReadArray<::arrow::Int8Type, int64_t>(::arrow::int8());
}

TEST(TestStatisticsRead, UInt8) {
  TestStatisticsReadArray<::arrow::UInt8Type, uint64_t>(::arrow::uint8());
}

TEST(TestStatisticsRead, Int16) {
  TestStatisticsReadArray<::arrow::Int16Type, int64_t>(::arrow::int16());
}

TEST(TestStatisticsRead, UInt16) {
  TestStatisticsReadArray<::arrow::UInt16Type, uint64_t>(::arrow::uint16());
}

TEST(TestStatisticsRead, Int32) {
  TestStatisticsReadArray<::arrow::Int32Type, int64_t>(::arrow::int32());
}

TEST(TestStatisticsRead, UInt32) {
  TestStatisticsReadArray<::arrow::UInt32Type, uint64_t>(::arrow::uint32());
}

TEST(TestStatisticsRead, Int64) {
  TestStatisticsReadArray<::arrow::Int64Type, int64_t>(::arrow::int64());
}

TEST(TestStatisticsRead, UInt64) {
  TestStatisticsReadArray<::arrow::UInt64Type, uint64_t>(::arrow::uint64());
}

TEST(TestStatisticsRead, Float) {
  TestStatisticsReadArray<::arrow::FloatType, double>(::arrow::float32());
}

TEST(TestStatisticsRead, Double) {
  TestStatisticsReadArray<::arrow::DoubleType, double>(::arrow::float64());
}

TEST(TestStatisticsRead, Date32) {
  TestStatisticsReadArray<::arrow::Date32Type, int64_t>(::arrow::date32());
}

TEST(TestStatisticsRead, Time32) {
  TestStatisticsReadArray<::arrow::Time32Type, int64_t>(
      ::arrow::time32(::arrow::TimeUnit::MILLI));
}

TEST(TestStatisticsRead, Time64) {
  TestStatisticsReadArray<::arrow::Time64Type, int64_t>(
      ::arrow::time64(::arrow::TimeUnit::MICRO));
}

TEST(TestStatisticsRead, TimestampMilli) {
  TestStatisticsReadArray<::arrow::TimestampType, int64_t>(
      ::arrow::timestamp(::arrow::TimeUnit::MILLI));
}

TEST(TestStatisticsRead, TimestampMicro) {
  TestStatisticsReadArray<::arrow::TimestampType, int64_t>(
      ::arrow::timestamp(::arrow::TimeUnit::MICRO));
}

TEST(TestStatisticsRead, TimestampNano) {
  TestStatisticsReadArray<::arrow::TimestampType, int64_t>(
      ::arrow::timestamp(::arrow::TimeUnit::NANO));
}

TEST(TestStatisticsRead, Duration) {
  TestStatisticsReadArray<::arrow::DurationType, int64_t>(
      ::arrow::duration(::arrow::TimeUnit::NANO));
}

TEST(TestStatisticsRead, MultipleRowGroupsDefault) {
  auto arrow_type = ::arrow::int32();
  auto built_array = ArrayFromJSON(arrow_type, R"([1, null, -1])");
  auto writer_properties = WriterProperties::Builder().max_row_group_length(2)->build();
  ASSERT_OK_AND_ASSIGN(
      auto read_array,
      StatisticsReadArray(arrow_type, std::move(built_array), writer_properties));
  auto typed_read_array = std::static_pointer_cast<::arrow::Int32Array>(read_array);
  auto statistics = typed_read_array->statistics();
  ASSERT_EQ(nullptr, statistics);
}

TEST(TestStatisticsRead, MultipleRowGroupsShouldLoadStatistics) {
  auto arrow_type = ::arrow::int32();
  auto built_array = ArrayFromJSON(arrow_type, R"([1, null, -1])");
  auto writer_properties = WriterProperties::Builder().max_row_group_length(2)->build();
  ArrowReaderProperties reader_properties;
  reader_properties.set_should_load_statistics(true);
  ASSERT_OK_AND_ASSIGN(auto read_array,
                       StatisticsReadArray(arrow_type, std::move(built_array),
                                           writer_properties, reader_properties));
  // If we use should_load_statistics, reader doesn't load multiple
  // row groups at once. So the first array in the read chunked array
  // has only 2 elements.
  ASSERT_EQ(2, read_array->length());
  auto typed_read_array = std::static_pointer_cast<::arrow::Int32Array>(read_array);
  auto statistics = typed_read_array->statistics();
  ASSERT_NE(nullptr, statistics);
  ASSERT_EQ(true, statistics->null_count.has_value());
  ASSERT_EQ(true, std::holds_alternative<int64_t>(statistics->null_count.value()));
  ASSERT_EQ(1, std::get<int64_t>(statistics->null_count.value()));
  ASSERT_EQ(false, statistics->distinct_count.has_value());
  ASSERT_EQ(true, statistics->min.has_value());
  // This is not -1 because this array has only the first 2 elements.
  ASSERT_EQ(1, std::get<int64_t>(*statistics->min));
  ASSERT_EQ(true, statistics->is_min_exact);
  ASSERT_EQ(true, statistics->max.has_value());
  ASSERT_EQ(1, std::get<int64_t>(*statistics->max));
  ASSERT_EQ(true, statistics->is_max_exact);
}

}  // namespace parquet::arrow
