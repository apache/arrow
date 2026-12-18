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

#include <algorithm>
#include <limits>
#include <memory>
#include <random>
#include <tuple>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include "arrow/array.h"
#include "arrow/array/builder_nested.h"
#include "arrow/io/memory.h"
#include "arrow/io/test_common.h"
#include "arrow/record_batch.h"
#include "arrow/table.h"
#include "arrow/testing/builder.h"
#include "arrow/testing/gtest_util.h"
#include "arrow/util/compression.h"
#include "arrow/util/config.h"
#include "arrow/util/range.h"
#include "parquet/arrow/reader.h"
#include "parquet/arrow/writer.h"
#include "parquet/metadata.h"
#include "parquet/page_index.h"
#include "parquet/row_selection.h"
#include "parquet/thrift_internal.h"

#ifdef PARQUET_REQUIRE_ENCRYPTION
#  include "arrow/util/secure_string.h"
#  include "parquet/encryption/encryption.h"
#endif

namespace parquet::arrow {
namespace {

using ::arrow::ArrayFromJSON;
using ::arrow::Result;
using ::arrow::Table;
using ::arrow::internal::Iota;
struct IntervalRange {
  int64_t start;
  int64_t length;
};

// Map the expected row slices of a fixture to a sequence of scan decisions.
RowSelection SelectSlices(const std::vector<IntervalRange>& slices) {
  std::vector<RowSelector> runs;
  int64_t position = 0;
  for (auto [start, length] : slices) {
    runs.push_back(RowSelector::Skip(start - position));
    runs.push_back(RowSelector::Select(length));
    position = start + length;
  }
  return RowSelection(runs);
}

std::shared_ptr<Table> SelectionTestTable() {
  const auto list_type = ::arrow::list(::arrow::int32());
  const auto struct_type = ::arrow::struct_(
      {::arrow::field("a", ::arrow::int32()), ::arrow::field("b", list_type)});
  const auto map_type = ::arrow::map(::arrow::utf8(), ::arrow::int32());
  const auto fixed_type = ::arrow::fixed_size_list(::arrow::int32(), 2);
  auto schema = ::arrow::schema({
      ::arrow::field("id", ::arrow::int32(), false),
      ::arrow::field("optional", ::arrow::int64()),
      ::arrow::field("text", ::arrow::utf8()),
      ::arrow::field("flag", ::arrow::boolean()),
      ::arrow::field("list", list_type),
      ::arrow::field("struct", struct_type),
      ::arrow::field("map", map_type),
      ::arrow::field("fixed", fixed_type),
      ::arrow::field("null", ::arrow::null()),
  });
  return Table::Make(
      schema,
      {
          ArrayFromJSON(::arrow::int32(), "[0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15]"),
          ArrayFromJSON(::arrow::int64(),
                        "[0,null,2,3,null,5,6,null,8,9,10,null,12,13,null,15]"),
          ArrayFromJSON(
              ::arrow::utf8(),
              R"(["a",null,"ccc","a","eeeee","f","gg","h",null,"j","kk","llll","m","nn",null,"ppp"])"),
          ArrayFromJSON(::arrow::boolean(),
                        "[true,null,false,true,false,null,true,false,true,null,false,"
                        "true,true,false,null,true]"),
          ArrayFromJSON(list_type,
                        "[[0,1],null,[],[3],[4,null,40],[],[6,60],[7],null,[9],[],[11,"
                        "null],[12],[13,130],null,[15]]"),
          ArrayFromJSON(
              struct_type,
              R"([{"a":0,"b":[0,1]},null,{"a":2,"b":[]},{"a":null,"b":[3]},{"a":4,"b":null},{"a":5,"b":[5,50]},null,{"a":7,"b":[]},{"a":8,"b":[null]},null,{"a":10,"b":[10]},{"a":11,"b":[]},{"a":12,"b":[12,120]},{"a":13,"b":null},null,{"a":15,"b":[15]}])"),
          ArrayFromJSON(
              map_type,
              R"([[["a",0]],null,[],[["b",3],["c",null]],[],[["d",5]],null,[["e",7]],[],[["f",9]],null,[],[["g",12]],[["h",13]],null,[["i",15]]])"),
          ArrayFromJSON(fixed_type,
                        "[[0,1],null,[2,3],[3,null],[4,5],[5,6],null,[7,8],[8,9],[9,10],["
                        "10,11],null,[12,13],[13,14],null,[15,16]]"),
          std::make_shared<::arrow::NullArray>(16),
      });
}

Result<std::shared_ptr<::arrow::Buffer>> WriteSelectionTable(
    const std::shared_ptr<Table>& table,
    std::shared_ptr<WriterProperties> properties = default_writer_properties()) {
  ARROW_ASSIGN_OR_RAISE(auto sink, ::arrow::io::BufferOutputStream::Create());
  auto arrow_properties = ArrowWriterProperties::Builder().store_schema()->build();
  ARROW_RETURN_NOT_OK(WriteTable(*table, ::arrow::default_memory_pool(), sink, 5,
                                 properties, arrow_properties));
  return sink->Finish();
}

Result<std::unique_ptr<FileReader>> OpenSelectionFile(
    const std::shared_ptr<::arrow::Buffer>& buffer,
    ArrowReaderProperties properties = ArrowReaderProperties()) {
  FileReaderBuilder builder;
  ARROW_RETURN_NOT_OK(builder.Open(std::make_shared<::arrow::io::BufferReader>(buffer)));
  return builder.properties(properties)->Build();
}

Result<std::unique_ptr<::arrow::RecordBatchReader>> ReadSelection(
    FileReader& file, RowSelection selection, std::vector<int> columns) {
  return file.GetRecordBatchReaderBuilder()
      .WithRowSelection(std::move(selection))
      .WithProjection(std::move(columns))
      .Build();
}

Result<std::shared_ptr<Table>> ExpectedSelection(const std::shared_ptr<Table>& full,
                                                 const RowSelection& selection) {
  std::vector<std::shared_ptr<Table>> slices;
  int64_t row = 0;
  for (auto run : selection.selectors()) {
    if (!run.skip) slices.push_back(full->Slice(row, run.row_count));
    row += run.row_count;
  }
  if (slices.empty()) {
    return full->Slice(0, 0);
  }
  return ::arrow::ConcatenateTables(slices);
}

// Dictionary encoding, page index, pre-buffering, threading and page version are
// independent settings. None should affect which logical rows are returned.
class TestRowSelectionReader
    : public ::testing::TestWithParam<
          std::tuple<bool, bool, bool, bool, ParquetDataPageVersion>> {};

TEST_P(TestRowSelectionReader, MatchesFullReadAcrossBatchesAndRowGroups) {
  const auto [dictionary, page_index, pre_buffer, threads, version] = GetParam();
  WriterProperties::Builder writer;
  writer.data_pagesize(32)->write_batch_size(1)->data_page_version(version);
  if (!dictionary) writer.disable_dictionary();
  if (page_index)
    writer.enable_write_page_index();
  else
    writer.disable_write_page_index();
  ASSERT_OK_AND_ASSIGN(auto buffer,
                       WriteSelectionTable(SelectionTestTable(), writer.build()));
  ArrowReaderProperties properties;
  properties.set_pre_buffer(pre_buffer);
  properties.set_use_threads(threads);
  ASSERT_OK_AND_ASSIGN(auto file, OpenSelectionFile(buffer, properties));
  ASSERT_OK_AND_ASSIGN(auto full, file->ReadTable());
  ::arrow::AssertTablesEqual(*SelectionTestTable(), *full, false);
  const auto columns = Iota(file->parquet_reader()->metadata()->num_columns());
  const std::vector<std::vector<IntervalRange>> cases{
      {},
      {{0, 16}},
      {{0, 1}},
      {{15, 1}},
      {{5, 5}},
      {{4, 3}},
      {{1, 2}, {4, 2}, {8, 1}, {11, 2}, {15, 1}},
      {{0, 1}, {1, 3}, {15, 1}},
      {{0, 5}, {5, 11}},
  };
  for (const int64_t batch_size : {1, 3, 64}) {
    file->set_batch_size(batch_size);
    SCOPED_TRACE(batch_size);
    for (const auto& ranges : cases) {
      SCOPED_TRACE(::testing::PrintToString(ranges));
      auto selection = SelectSlices(ranges);
      ASSERT_OK_AND_ASSIGN(auto reader, ReadSelection(*file, selection, columns));
      std::vector<std::shared_ptr<::arrow::RecordBatch>> batches;
      while (true) {
        ASSERT_OK_AND_ASSIGN(auto batch, reader->Next());
        if (!batch) break;
        ASSERT_GT(batch->num_rows(), 0);
        ASSERT_LE(batch->num_rows(), batch_size);
        ASSERT_OK(batch->ValidateFull());
        batches.push_back(std::move(batch));
      }
      // End-of-stream is stable after the selection is exhausted.
      ASSERT_OK_AND_ASSIGN(auto end, reader->Next());
      ASSERT_EQ(end, nullptr);
      ASSERT_OK_AND_ASSIGN(auto actual,
                           Table::FromRecordBatches(reader->schema(), batches));
      ASSERT_OK_AND_ASSIGN(auto expected, ExpectedSelection(full, selection));
      ::arrow::AssertTablesEqual(*expected, *actual, false);
    }
  }
}

INSTANTIATE_TEST_SUITE_P(
    Settings, TestRowSelectionReader,
    ::testing::Combine(::testing::Bool(), ::testing::Bool(), ::testing::Bool(),
                       ::testing::Bool(),
                       ::testing::Values(ParquetDataPageVersion::V1,
                                         ParquetDataPageVersion::V2)));

TEST(RowSelectionReader, ProjectionAndZeroColumns) {
  ASSERT_OK_AND_ASSIGN(auto buffer, WriteSelectionTable(SelectionTestTable()));
  ASSERT_OK_AND_ASSIGN(auto file, OpenSelectionFile(buffer));
  file->set_batch_size(2);
  auto selection = SelectSlices({{1, 2}, {9, 3}});
  for (const auto& columns : std::vector<std::vector<int>>{{1, 0}, {2}, {}}) {
    ASSERT_OK_AND_ASSIGN(auto full, file->ReadTable(columns));
    ASSERT_OK_AND_ASSIGN(auto reader, ReadSelection(*file, selection, columns));
    ASSERT_OK_AND_ASSIGN(auto actual, reader->ToTable());
    ASSERT_OK_AND_ASSIGN(auto expected, ExpectedSelection(full, selection));
    ASSERT_EQ(actual->num_rows(), 5);
    ::arrow::AssertTablesEqual(*expected, *actual, false);
  }
}

TEST(RowSelectionReader, BatchesCanSpanRowGroups) {
  ASSERT_OK_AND_ASSIGN(auto buffer, WriteSelectionTable(SelectionTestTable()));
  ASSERT_OK_AND_ASSIGN(auto file, OpenSelectionFile(buffer));
  file->set_batch_size(64);
  auto selection = SelectSlices({{1, 2}, {4, 7}, {15, 1}});
  ASSERT_OK_AND_ASSIGN(auto reader, ReadSelection(*file, selection, {0}));
  ASSERT_OK_AND_ASSIGN(auto batch, reader->Next());
  ASSERT_NE(batch, nullptr);
  ASSERT_OK(batch->ValidateFull());
  ASSERT_EQ(batch->num_rows(), 10);
  ::arrow::AssertArraysEqual(*ArrayFromJSON(::arrow::int32(), "[1,2,4,5,6,7,8,9,10,15]"),
                             *batch->column(0));
  ASSERT_OK_AND_ASSIGN(auto end, reader->Next());
  ASSERT_EQ(end, nullptr);

  // Full selection retains the existing reader's batching behavior.
  auto all = RowSelection({RowSelector::Select(16)});
  ASSERT_OK_AND_ASSIGN(auto selected, ReadSelection(*file, all, {0}));
  ASSERT_OK_AND_ASSIGN(auto unfiltered,
                       file->GetRecordBatchReader(Iota(file->num_row_groups()), {0}));
  while (true) {
    ASSERT_OK_AND_ASSIGN(auto expected, unfiltered->Next());
    ASSERT_OK_AND_ASSIGN(auto actual, selected->Next());
    ASSERT_EQ(actual == nullptr, expected == nullptr);
    if (!actual) break;
    ::arrow::AssertBatchesEqual(*expected, *actual);
  }
}

TEST(RowSelectionReader, SelectionFollowsRowGroupOrder) {
  const auto input = SelectionTestTable();
  ASSERT_OK_AND_ASSIGN(auto buffer, WriteSelectionTable(input));
  ASSERT_OK_AND_ASSIGN(auto file, OpenSelectionFile(buffer));
  // Groups 2 and 0 contain file rows [10, 15) and [0, 5).
  auto scan = file->GetRecordBatchReaderBuilder();
  scan.WithRowGroups({2, 0}).WithRowSelection(
      RowSelection({RowSelector::Skip(3), RowSelector::Select(4)}));
  ASSERT_OK_AND_ASSIGN(auto reader, scan.Build());
  ASSERT_OK_AND_ASSIGN(auto actual, reader->ToTable());
  ASSERT_OK(actual->ValidateFull());
  ASSERT_OK_AND_ASSIGN(auto expected, ::arrow::ConcatenateTables(
                                          {input->Slice(13, 2), input->Slice(0, 2)}));
  ::arrow::AssertTablesEqual(*expected, *actual, false);

  ASSERT_OK_AND_ASSIGN(reader, scan.WithProjection({}).Build());
  ASSERT_OK_AND_ASSIGN(actual, reader->ToTable());
  EXPECT_EQ(actual->num_columns(), 0);
  EXPECT_EQ(actual->num_rows(), 4);
  ASSERT_OK_AND_ASSIGN(reader, scan.WithRowGroups({2}).Build());
  ASSERT_RAISES(Invalid, reader->ToTable());
  ASSERT_RAISES(Invalid,
                scan.WithRowGroups({99}).WithRowSelection(RowSelection{}).Build());

  ASSERT_OK_AND_ASSIGN(reader, file->GetRecordBatchReaderBuilder().Build());
  ASSERT_OK_AND_ASSIGN(actual, reader->ToTable());
  ::arrow::AssertTablesEqual(*input, *actual, false);
  ASSERT_OK_AND_ASSIGN(reader,
                       file->GetRecordBatchReaderBuilder().WithRowGroups({}).Build());
  ASSERT_OK_AND_ASSIGN(actual, reader->ToTable());
  EXPECT_EQ(actual->num_rows(), 0);
}

TEST(RowSelectionReader, RepeatedRowGroupWithDifferentSelectedPages) {
  ASSERT_OK_AND_ASSIGN(auto input, SelectionTestTable()->SelectColumns({0}));
  auto props = WriterProperties::Builder()
                   .enable_write_page_index()
                   ->max_rows_per_page(1)
                   ->write_batch_size(1)
                   ->build();
  ASSERT_OK_AND_ASSIGN(auto buffer, WriteSelectionTable(input, props));
  ASSERT_OK_AND_ASSIGN(auto file, OpenSelectionFile(buffer));
  // The first visit needs the dictionary and one data page. The second visit
  // needs the full column chunk, which includes both cached ranges.
  ASSERT_OK_AND_ASSIGN(
      auto reader,
      file->GetRecordBatchReaderBuilder()
          .WithRowGroups({0, 0})
          .WithRowSelection(RowSelection(
              {RowSelector::Select(1), RowSelector::Skip(4), RowSelector::Select(5)}))
          .Build());
  ASSERT_OK_AND_ASSIGN(auto actual, reader->ToTable());
  ASSERT_OK(actual->ValidateFull());
  ASSERT_OK_AND_ASSIGN(auto expected, ::arrow::ConcatenateTables(
                                          {input->Slice(0, 1), input->Slice(0, 5)}));
  ::arrow::AssertTablesEqual(*expected, *actual, false);
}

TEST(RowSelectionReader, EndOfScanMatchesParquetRsAuto) {
  auto input = SelectionTestTable();
  ASSERT_OK(input->ValidateFull());
  ASSERT_OK_AND_ASSIGN(auto sink, ::arrow::io::BufferOutputStream::Create());
  ASSERT_OK(WriteTable(*input, ::arrow::default_memory_pool(), sink, input->num_rows()));
  ASSERT_OK_AND_ASSIGN(auto buffer, sink->Finish());
  ASSERT_OK_AND_ASSIGN(auto file, OpenSelectionFile(buffer));
  file->set_batch_size(3);
  const auto take = RowSelector::Select;
  const auto skip = RowSelector::Skip;
  struct Case {
    std::vector<RowSelector> runs;
    int64_t rows_before_eof_or_error;
    bool error;
  };
  // One row group of 16 rows. Auto switches to selectors at 32 rows per run.
  for (const auto& c :
       std::vector<Case>{{{take(31)}, 15, true},
                         {{take(32)}, 16, false},
                         {{skip(16), take(1)}, 0, true},
                         {{skip(16), take(48)}, 0, false},
                         {{skip(17), take(47)}, 0, true},
                         {{take(1), skip(100)}, 1, false},
                         {{skip(64)}, 0, false},
                         {{take(1), skip(20), take(1)}, 0, true},
                         {{take(17), skip(1), take(78)}, 15, true},
                         {{take(20), skip(1), take(75)}, 16, true},
                         {{take(21), skip(1), take(74)}, 16, false},
                         {{take(std::numeric_limits<int64_t>::max())}, 16, false}}) {
    SCOPED_TRACE(::testing::PrintToString(c.runs));
    for (const auto& columns : std::vector<std::vector<int>>{{0}, {}}) {
      ASSERT_OK_AND_ASSIGN(auto reader,
                           ReadSelection(*file, RowSelection(c.runs), columns));
      int64_t rows = 0;
      while (rows < c.rows_before_eof_or_error) {
        ASSERT_OK_AND_ASSIGN(auto batch, reader->Next());
        ASSERT_NE(batch, nullptr);
        ASSERT_OK(batch->ValidateFull());
        ASSERT_GT(batch->num_rows(), 0);
        rows += batch->num_rows();
      }
      ASSERT_EQ(rows, c.rows_before_eof_or_error);
      if (c.error) {
        ASSERT_RAISES(Invalid, reader->Next());
      } else {
        ASSERT_OK_AND_ASSIGN(auto end, reader->Next());
        ASSERT_EQ(end, nullptr);
      }
    }
  }
}

TEST(RowSelectionReader, ReadsLastGroupBeforeReportingShortRead) {
  // Three complete batches of five rows, then a single row in the last group.
  ASSERT_OK_AND_ASSIGN(auto buffer, WriteSelectionTable(SelectionTestTable()));
  auto source = std::make_shared<::arrow::io::BufferReader>(buffer);
  std::shared_ptr<::arrow::io::TrackedRandomAccessFile> tracked =
      ::arrow::io::TrackedRandomAccessFile::Make(source.get());
  FileReaderBuilder builder;
  ASSERT_OK(builder.Open(tracked));
  ArrowReaderProperties props;
  props.set_pre_buffer(false);
  props.set_batch_size(5);
  ASSERT_OK_AND_ASSIGN(auto file, builder.properties(props)->Build());
  ASSERT_OK_AND_ASSIGN(
      auto reader, ReadSelection(*file, RowSelection({RowSelector::Select(31)}), {0}));
  for (int i = 0; i < 3; ++i) {
    ASSERT_OK_AND_ASSIGN(auto batch, reader->Next());
    ASSERT_NE(batch, nullptr);
    ASSERT_EQ(batch->num_rows(), 5);
    ASSERT_OK(batch->ValidateFull());
  }
  tracked->ResetStats();
  ASSERT_RAISES(Invalid, reader->Next());
  EXPECT_GT(tracked->num_reads(), 0);
}

TEST(RowSelectionReader, AutoConsumesSelectorsAcrossRowGroups) {
  // Four groups of 5, 5, 5 and 1 rows. The third logical batch has only
  // four rows left. A short selector read advances by the request size.
  auto input = SelectionTestTable();
  ASSERT_OK(input->ValidateFull());
  ASSERT_OK_AND_ASSIGN(auto buffer, WriteSelectionTable(input));
  ASSERT_OK_AND_ASSIGN(auto file, OpenSelectionFile(buffer));
  file->set_batch_size(6);
  const auto take = RowSelector::Select;
  const auto skip = RowSelector::Skip;
  const std::vector<int64_t> prefix{6, 6};
  const std::vector<int64_t> all{6, 6, 4};
  struct Case {
    std::vector<RowSelector> runs;
    std::vector<int64_t> batches;
    bool error;
  };
  // For the last three cases, the skip is reached in the third logical
  // batch, the next batch, or never.
  for (const auto& c : std::vector<Case>{{{take(31)}, prefix, true},
                                         {{take(32)}, all, false},
                                         {{take(18), skip(1), take(77)}, prefix, true},
                                         {{take(19), skip(1), take(76)}, all, true},
                                         {{take(23), skip(1), take(72)}, all, false}}) {
    SCOPED_TRACE(::testing::PrintToString(c.runs));
    for (const auto& columns : std::vector<std::vector<int>>{{0, 4}, {5, 6, 7, 8}, {}}) {
      ASSERT_OK_AND_ASSIGN(auto reader,
                           ReadSelection(*file, RowSelection(c.runs), columns));
      ASSERT_OK_AND_ASSIGN(auto expected, file->ReadTable(columns));
      int64_t offset = 0;
      for (int64_t size : c.batches) {
        ASSERT_OK_AND_ASSIGN(auto batch, reader->Next());
        ASSERT_NE(batch, nullptr);
        ASSERT_OK(batch->ValidateFull());
        ASSERT_EQ(batch->num_rows(), size);
        ASSERT_OK_AND_ASSIGN(auto actual, Table::FromRecordBatches({batch}));
        ::arrow::AssertTablesEqual(*expected->Slice(offset, size), *actual, false);
        offset += size;
      }
      if (c.error) {
        ASSERT_RAISES(Invalid, reader->Next());
      } else {
        ASSERT_OK_AND_ASSIGN(auto end, reader->Next());
        ASSERT_EQ(end, nullptr);
      }
    }
  }
}

TEST(RowSelectionReader, RepeatedGroupUsesFileRowCountAsBatchLimit) {
  auto input = SelectionTestTable();
  ASSERT_OK(input->ValidateFull());
  ASSERT_OK_AND_ASSIGN(auto sink, ::arrow::io::BufferOutputStream::Create());
  ASSERT_OK(WriteTable(*input, ::arrow::default_memory_pool(), sink, input->num_rows()));
  ASSERT_OK_AND_ASSIGN(auto buffer, sink->Finish());
  ASSERT_OK_AND_ASSIGN(auto file, OpenSelectionFile(buffer));
  file->set_batch_size(128);
  for (const auto& columns : std::vector<std::vector<int>>{{0}, {}}) {
    for (int64_t count : {32, 34}) {
      ASSERT_OK_AND_ASSIGN(
          auto reader, file->GetRecordBatchReaderBuilder()
                           .WithRowGroups({0, 0})
                           .WithProjection(columns)
                           .WithRowSelection(RowSelection({RowSelector::Select(count)}))
                           .Build());
      for (int visit = 0; visit < 2; ++visit) {
        ASSERT_OK_AND_ASSIGN(auto batch, reader->Next());
        ASSERT_NE(batch, nullptr);
        ASSERT_OK(batch->ValidateFull());
        EXPECT_EQ(batch->num_rows(), input->num_rows());
      }
      ASSERT_OK_AND_ASSIGN(auto end, reader->Next());
      ASSERT_EQ(end, nullptr);
    }
  }
}

TEST(RowSelectionReader, InvalidArgumentsAndSelectionLifetime) {
  ASSERT_OK_AND_ASSIGN(auto buffer, WriteSelectionTable(SelectionTestTable()));
  ASSERT_OK_AND_ASSIGN(auto file, OpenSelectionFile(buffer));
  // Keep the existing braced row-group overload source-compatible.
  ASSERT_OK(file->GetRecordBatchReader({}, std::vector<int>{0}));
  for (const auto& ranges :
       std::vector<std::vector<IntervalRange>>{{}, {{1, 1}}, {{0, 16}}}) {
    auto selection = SelectSlices(ranges);
    ASSERT_RAISES(Invalid, ReadSelection(*file, selection, {-1}));
    ASSERT_RAISES(Invalid, ReadSelection(*file, selection, {100}));
    file->set_batch_size(0);
    ASSERT_RAISES(Invalid, ReadSelection(*file, selection, {}));
    ASSERT_RAISES(Invalid,
                  file->GetRecordBatchReaderBuilder().WithProjection({}).Build());
    file->set_batch_size(3);
  }
  std::unique_ptr<::arrow::RecordBatchReader> reader;
  {
    auto selection = RowSelection({RowSelector::Skip(2), RowSelector::Select(2)});
    ASSERT_OK_AND_ASSIGN(reader, ReadSelection(*file, selection, {0}));
  }
  ASSERT_OK_AND_ASSIGN(auto actual, reader->ToTable());
  ASSERT_OK_AND_ASSIGN(auto full, file->ReadTable(std::vector<int>{0}));
  ::arrow::AssertTablesEqual(*full->Slice(2, 2), *actual, false);
}

TEST(RowSelectionReader, InconsistentFileRowCount) {
  ASSERT_OK_AND_ASSIGN(auto buffer, WriteSelectionTable(SelectionTestTable()));
  ASSERT_OK_AND_ASSIGN(auto original, OpenSelectionFile(buffer));
  const auto serialized = original->parquet_reader()->metadata()->SerializeToString();
  for (int64_t file_rows : {0, 15, 17}) {
    SCOPED_TRACE(file_rows);
    format::FileMetaData thrift_metadata;
    ThriftDeserializer(default_reader_properties())
        .DeserializeMessage(reinterpret_cast<const uint8_t*>(serialized.data()),
                            static_cast<int64_t>(serialized.size()), &thrift_metadata);
    thrift_metadata.num_rows = file_rows;
    ThriftSerializer serializer;
    const auto modified = serializer.SerializeToString(&thrift_metadata);
    auto metadata =
        FileMetaData::Make(modified.data(), static_cast<int64_t>(modified.size()));
    FileReaderBuilder builder;
    ASSERT_OK(builder.Open(std::make_shared<::arrow::io::BufferReader>(buffer),
                           default_reader_properties(), metadata));
    ASSERT_OK_AND_ASSIGN(auto file, builder.Build());
    for (const auto& columns : std::vector<std::vector<int>>{{0}, {}}) {
      // An empty selection must never fall through to the full-read fast path,
      // even if the footer incorrectly reports a zero-row file.
      ASSERT_OK_AND_ASSIGN(auto reader, ReadSelection(*file, RowSelection{}, columns));
      ASSERT_OK_AND_ASSIGN(auto empty, reader->ToTable());
      ASSERT_EQ(empty->num_rows(), 0);
      if (file_rows > 0) {
        auto all = RowSelection({RowSelector::Select(file_rows)});
        ASSERT_RAISES(Invalid, ReadSelection(*file, all, columns));
      } else {
        ASSERT_RAISES(Invalid, file->GetRecordBatchReaderBuilder()
                                   .WithRowGroups({0})
                                   .WithProjection(columns)
                                   .WithRowSelection(SelectSlices({{0, 1}}))
                                   .Build());
      }
    }
  }
}

TEST(RowSelectionReader, EmptyFile) {
  ASSERT_OK_AND_ASSIGN(auto buffer,
                       WriteSelectionTable(SelectionTestTable()->Slice(0, 0)));
  ASSERT_OK_AND_ASSIGN(auto file, OpenSelectionFile(buffer));
  auto selection = RowSelection{};
  for (const auto& columns : std::vector<std::vector<int>>{{0}, {}}) {
    ASSERT_OK_AND_ASSIGN(auto reader, ReadSelection(*file, selection, columns));
    ASSERT_OK_AND_ASSIGN(auto result, reader->ToTable());
    EXPECT_EQ(result->num_rows(), 0);
    EXPECT_EQ(result->num_columns(), columns.size());
  }
}

TEST(RowSelectionReader, ExposedDictionaryAcrossRowGroups) {
  ASSERT_OK_AND_ASSIGN(auto table, SelectionTestTable()->SelectColumns({2}));
  ASSERT_OK_AND_ASSIGN(auto buffer, WriteSelectionTable(table));
  ArrowReaderProperties properties;
  properties.set_read_dictionary(0, true);
  ASSERT_OK_AND_ASSIGN(auto file, OpenSelectionFile(buffer, properties));
  ASSERT_OK_AND_ASSIGN(auto full, file->ReadTable());
  auto selection = SelectSlices({{0, 2}, {3, 4}, {9, 3}, {14, 2}});
  ASSERT_OK_AND_ASSIGN(auto expected, ExpectedSelection(full, selection));
  for (const int64_t batch_size : {1, 3, 64}) {
    file->set_batch_size(batch_size);
    ASSERT_OK_AND_ASSIGN(auto reader, ReadSelection(*file, selection, {0}));
    ASSERT_OK_AND_ASSIGN(auto result, reader->ToTable());
    ASSERT_EQ(result->field(0)->type()->id(), ::arrow::Type::DICTIONARY);
    ::arrow::AssertTablesEqual(*expected, *result, false);
  }
}

TEST(RowSelectionReader, DoesNotAttachUnfilteredStatistics) {
  ASSERT_OK_AND_ASSIGN(auto buffer, WriteSelectionTable(SelectionTestTable()));
  ArrowReaderProperties properties;
  properties.set_should_load_statistics(true);
  ASSERT_OK_AND_ASSIGN(auto file, OpenSelectionFile(buffer, properties));
  auto selection = SelectSlices({{1, 1}, {3, 1}});
  ASSERT_OK_AND_ASSIGN(auto reader, ReadSelection(*file, selection, {0, 1}));
  ASSERT_OK_AND_ASSIGN(auto result, reader->ToTable());
  for (const auto& column : result->columns()) {
    for (const auto& chunk : column->chunks()) {
      EXPECT_EQ(chunk->data()->statistics, nullptr);
    }
  }
  ASSERT_OK_AND_ASSIGN(auto expected, ExpectedSelection(SelectionTestTable(), selection));
  ASSERT_OK_AND_ASSIGN(expected, expected->SelectColumns({0, 1}));
  ::arrow::AssertTablesEqual(*expected, *result, false);
}

TEST(RowSelectionReader, SelectAllWithStatistics) {
  ASSERT_OK_AND_ASSIGN(auto input, SelectionTestTable()->SelectColumns({0}));
  ASSERT_OK_AND_ASSIGN(auto buffer, WriteSelectionTable(input));
  ArrowReaderProperties properties;
  properties.set_should_load_statistics(true);
  ASSERT_OK_AND_ASSIGN(auto file, OpenSelectionFile(buffer, properties));
  for (int64_t size : {2, 16}) {
    SCOPED_TRACE(size);
    file->set_batch_size(size);
    ASSERT_OK_AND_ASSIGN(auto reader, ReadSelection(*file, SelectSlices({{0, 16}}), {0}));
    ASSERT_OK_AND_ASSIGN(auto result, reader->ToTable());
    ASSERT_OK(result->ValidateFull());
    EXPECT_EQ(result->num_rows(), input->num_rows());
    EXPECT_EQ(result->column(0)->chunk(0)->data()->statistics, nullptr);
    ::arrow::AssertTablesEqual(*input, *result, false);
  }
}

TEST(RowSelectionReader, RandomizedAgainstFullRead) {
  ASSERT_OK_AND_ASSIGN(auto buffer, WriteSelectionTable(SelectionTestTable()));
  ASSERT_OK_AND_ASSIGN(auto file, OpenSelectionFile(buffer));
  ASSERT_OK_AND_ASSIGN(auto full, file->ReadTable());
  const auto columns = Iota(file->parquet_reader()->metadata()->num_columns());
  std::mt19937 random(39393);
  for (int trial = 0; trial < 100; ++trial) {
    SCOPED_TRACE(trial);
    std::vector<IntervalRange> ranges;
    std::vector<std::shared_ptr<Table>> rows;
    for (int64_t row = 0; row < full->num_rows(); ++row) {
      if (random() % 2) {
        ranges.push_back({row, 1});
        rows.push_back(full->Slice(row, 1));
      }
    }
    auto selection = SelectSlices(ranges);
    file->set_batch_size(1 + random() % 20);
    ASSERT_OK_AND_ASSIGN(auto reader, ReadSelection(*file, selection, columns));
    ASSERT_OK_AND_ASSIGN(auto actual, reader->ToTable());
    auto expected = full->Slice(0, 0);
    if (!rows.empty()) {
      ASSERT_OK_AND_ASSIGN(expected, ::arrow::ConcatenateTables(rows));
    }
    ::arrow::AssertTablesEqual(*expected, *actual, false);
  }
}

TEST(RowSelectionReader, LargeNestedRecordsAcrossPages) {
  ::arrow::Int32Builder ids;
  auto values = std::make_shared<::arrow::Int32Builder>();
  ::arrow::ListBuilder lists(::arrow::default_memory_pool(), values);
  constexpr int64_t num_rows = 4096;
  for (int64_t row = 0; row < num_rows; ++row) {
    ASSERT_OK(ids.Append(static_cast<int32_t>(row)));
    if (row % 7 == 0) {
      ASSERT_OK(lists.AppendNull());
      continue;
    }
    ASSERT_OK(lists.Append());
    // Long records cross the level read-ahead buffer; empty and nullable lists
    // ensure that skipped logical records are not counted as leaf values.
    const int length = row % 31 == 0 ? 2049 : static_cast<int>(row % 5);
    for (int i = 0; i < length; ++i) {
      if (i % 11 == 0) {
        ASSERT_OK(values->AppendNull());
      } else {
        ASSERT_OK(values->Append(static_cast<int32_t>(row + i)));
      }
    }
  }
  ASSERT_OK_AND_ASSIGN(auto id_array, ids.Finish());
  ASSERT_OK_AND_ASSIGN(auto list_array, lists.Finish());
  auto input = Table::Make(::arrow::schema({::arrow::field("id", ::arrow::int32(), false),
                                            ::arrow::field("items", list_array->type())}),
                           {id_array, list_array});
  ASSERT_OK(input->ValidateFull());
  for (bool dictionary : {false, true}) {
    WriterProperties::Builder properties;
    properties.enable_write_page_index()->data_pagesize(4096)->write_batch_size(64);
    if (!dictionary) properties.disable_dictionary();
    ASSERT_OK_AND_ASSIGN(auto sink, ::arrow::io::BufferOutputStream::Create());
    ASSERT_OK(WriteTable(*input, ::arrow::default_memory_pool(), sink, 1500,
                         properties.build()));
    ASSERT_OK_AND_ASSIGN(auto buffer, sink->Finish());
    ASSERT_OK_AND_ASSIGN(auto file, OpenSelectionFile(buffer));
    auto indexes = file->parquet_reader()->GetPageIndexReader()->RowGroup(0);
    ASSERT_NE(indexes, nullptr);
    auto id_index = indexes->GetOffsetIndex(0);
    auto items_index = indexes->GetOffsetIndex(1);
    ASSERT_NE(id_index, nullptr);
    ASSERT_NE(items_index, nullptr);
    ASSERT_LT(id_index->page_locations().size(), items_index->page_locations().size());
    for (int64_t batch_size : {1, 127, 2048}) {
      file->set_batch_size(batch_size);
      for (const auto& ranges : std::vector<std::vector<IntervalRange>>{
               // The last row falls on different pages in each column.
               {{0, 1}, {1499, 1}},
               {{30, 3}, {1023, 4}, {1498, 5}, {2999, 3}, {4090, 5}},
               {{1, 1400}, {1600, 1300}, {3100, 900}},
               {{31, 1}, {62, 1}, {1519, 1}, {3038, 1}}}) {
        SCOPED_TRACE(dictionary);
        SCOPED_TRACE(batch_size);
        SCOPED_TRACE(::testing::PrintToString(ranges));
        auto selection = SelectSlices(ranges);
        ASSERT_OK_AND_ASSIGN(auto reader, ReadSelection(*file, selection, {0, 1}));
        ASSERT_OK_AND_ASSIGN(auto actual, reader->ToTable());
        ASSERT_OK(actual->ValidateFull());
        ASSERT_OK_AND_ASSIGN(auto expected, ExpectedSelection(input, selection));
        ::arrow::AssertTablesEqual(*expected, *actual, false);
      }
    }
  }
}

TEST(RowSelectionReader, EmptySelectionDoesNotReadData) {
  ASSERT_OK_AND_ASSIGN(auto buffer, WriteSelectionTable(SelectionTestTable()));
  auto source = std::make_shared<::arrow::io::BufferReader>(buffer);
  std::shared_ptr<::arrow::io::TrackedRandomAccessFile> tracked =
      ::arrow::io::TrackedRandomAccessFile::Make(source.get());
  FileReaderBuilder builder;
  ASSERT_OK(builder.Open(tracked));
  ASSERT_OK_AND_ASSIGN(auto file, builder.Build());
  tracked->ResetStats();
  auto selection = RowSelection{};
  ASSERT_OK_AND_ASSIGN(auto reader, ReadSelection(*file, selection, {0}));
  ASSERT_OK_AND_ASSIGN(auto result, reader->ToTable());
  EXPECT_EQ(result->num_rows(), 0);
  EXPECT_EQ(tracked->num_reads(), 0);
}

TEST(RowSelectionReader, DoesNotReadUnselectedRowGroups) {
  ASSERT_OK_AND_ASSIGN(auto buffer, WriteSelectionTable(SelectionTestTable()));
  for (bool pre_buffer : {false, true}) {
    auto source = std::make_shared<::arrow::io::BufferReader>(buffer);
    std::shared_ptr<::arrow::io::TrackedRandomAccessFile> tracked =
        ::arrow::io::TrackedRandomAccessFile::Make(source.get());
    FileReaderBuilder builder;
    ASSERT_OK(builder.Open(tracked));
    ArrowReaderProperties properties;
    properties.set_pre_buffer(pre_buffer);
    ASSERT_OK_AND_ASSIGN(auto file, builder.properties(properties)->Build());
    const auto column = file->parquet_reader()->metadata()->RowGroup(3)->ColumnChunk(0);
    const int64_t start = column->has_dictionary_page() ? column->dictionary_page_offset()
                                                        : column->data_page_offset();
    const int64_t end = start + column->total_compressed_size();
    tracked->ResetStats();
    auto selection = SelectSlices({{15, 1}});
    ASSERT_OK_AND_ASSIGN(auto reader, ReadSelection(*file, selection, {0}));
    ASSERT_OK_AND_ASSIGN(auto result, reader->ToTable());
    EXPECT_EQ(result->num_rows(), 1);
    ASSERT_GT(tracked->num_reads(), 0);
    for (const auto& range : tracked->get_read_ranges()) {
      EXPECT_GE(range.offset, start);
      EXPECT_LE(range.offset + range.length, end);
    }
  }
}

TEST(RowSelectionReader, OffsetIndexSkipsUnselectedPageBytes) {
  ASSERT_OK_AND_ASSIGN(auto input, SelectionTestTable()->SelectColumns({0, 4}));
  auto writer_props = WriterProperties::Builder()
                          .enable_write_page_index()
                          ->max_rows_per_page(2)
                          ->write_batch_size(1)
                          ->build();
  ASSERT_OK_AND_ASSIGN(auto sink, ::arrow::io::BufferOutputStream::Create());
  ASSERT_OK(WriteTable(*input, ::arrow::default_memory_pool(), sink, input->num_rows(),
                       writer_props));
  ASSERT_OK_AND_ASSIGN(auto buffer, sink->Finish());
  const std::vector<IntervalRange> ranges{{3, 3}, {6, 1}, {7, 1}, {12, 2}};
  auto selection = SelectSlices(ranges);
  ASSERT_OK_AND_ASSIGN(auto expected, ExpectedSelection(input, selection));

  for (bool pre_buffer : {false, true}) {
    SCOPED_TRACE(pre_buffer);
    auto source = std::make_shared<::arrow::io::BufferReader>(buffer);
    std::shared_ptr<::arrow::io::TrackedRandomAccessFile> tracked =
        ::arrow::io::TrackedRandomAccessFile::Make(source.get());
    FileReaderBuilder builder;
    ASSERT_OK(builder.Open(tracked));
    ArrowReaderProperties props;
    props.set_pre_buffer(pre_buffer);
    props.set_batch_size(1);
    auto options = props.cache_options();
    options.hole_size_limit = 0;
    props.set_cache_options(options);
    ASSERT_OK_AND_ASSIGN(auto file, builder.properties(props)->Build());
    auto indexes = file->parquet_reader()->GetPageIndexReader()->RowGroup(0);
    std::vector<std::shared_ptr<OffsetIndex>> offsets{indexes->GetOffsetIndex(0),
                                                      indexes->GetOffsetIndex(1)};
    tracked->ResetStats();
    ASSERT_OK_AND_ASSIGN(auto reader, ReadSelection(*file, selection, {0, 1}));
    ASSERT_OK_AND_ASSIGN(auto first, reader->Next());
    ASSERT_NE(first, nullptr);
    ASSERT_OK(first->ValidateFull());
    ASSERT_EQ(first->num_rows(), 1);
    ASSERT_OK_AND_ASSIGN(auto first_table, Table::FromRecordBatches({first}));
    ::arrow::AssertTablesEqual(*expected->Slice(0, 1), *first_table, false);
    if (!pre_buffer) {
      // Row 3 ends an indexed page in both columns. Delimiting its list must
      // not read the next selected page until the caller asks for another row.
      for (const auto& index : offsets) {
        ASSERT_NE(index, nullptr);
        const auto& pages = index->page_locations();
        ASSERT_TRUE(std::any_of(pages.begin(), pages.end(),
                                [](const auto& p) { return p.first_row_index == 4; }));
        for (const auto& page : pages) {
          if (page.first_row_index <= 3) continue;
          for (const auto& read : tracked->get_read_ranges()) {
            EXPECT_FALSE(read.offset < page.offset + page.compressed_page_size &&
                         page.offset < read.offset + read.length)
                << "read ahead to page starting at row " << page.first_row_index;
          }
        }
      }
    }
    ASSERT_OK_AND_ASSIGN(auto actual, reader->ToTable());
    ASSERT_OK(actual->ValidateFull());
    ::arrow::AssertTablesEqual(*expected->Slice(1), *actual, false);

    for (const auto& offset_index : offsets) {
      ASSERT_NE(offset_index, nullptr);
      const auto& pages = offset_index->page_locations();
      std::vector<::arrow::io::ReadRange> expected_pages;
      int skipped_pages = 0;
      for (size_t i = 0; i < pages.size(); ++i) {
        const auto& page = pages[i];
        const auto end_row =
            i + 1 < pages.size() ? pages[i + 1].first_row_index : input->num_rows();
        const bool selected =
            std::any_of(ranges.begin(), ranges.end(), [&](const auto& r) {
              return r.start < end_row && page.first_row_index < r.start + r.length;
            });
        if (selected) expected_pages.push_back({page.offset, page.compressed_page_size});
        bool touched = false;
        for (const auto& read : tracked->get_read_ranges()) {
          if (read.offset < page.offset + page.compressed_page_size &&
              page.offset < read.offset + read.length) {
            touched = true;
            break;
          }
        }
        EXPECT_EQ(selected, touched) << "page " << i << " at offset " << page.offset;
        skipped_pages += !selected;
      }
      EXPECT_GT(skipped_pages, 0);
      EXPECT_EQ(selection.ScanRanges(pages), expected_pages);
    }
  }
}

TEST(RowSelectionReader, AlignsIndexedAndUnindexedColumns) {
  ASSERT_OK_AND_ASSIGN(auto input, SelectionTestTable()->SelectColumns({0, 4}));
  auto writer_props = WriterProperties::Builder()
                          .disable_write_page_index()
                          ->enable_write_page_index("id")
                          ->max_rows_per_page(1)
                          ->write_batch_size(1)
                          ->build();
  ASSERT_OK_AND_ASSIGN(auto buffer, WriteSelectionTable(input, writer_props));
  const auto selection = SelectSlices({{2, 2}, {7, 2}, {14, 2}});
  ASSERT_OK_AND_ASSIGN(auto expected, ExpectedSelection(input, selection));
  for (bool pre_buffer : {false, true}) {
    SCOPED_TRACE(pre_buffer);
    ArrowReaderProperties props;
    props.set_pre_buffer(pre_buffer);
    props.set_batch_size(1);
    ASSERT_OK_AND_ASSIGN(auto file, OpenSelectionFile(buffer, props));
    auto indexes = file->parquet_reader()->GetPageIndexReader()->RowGroup(0);
    ASSERT_NE(indexes, nullptr);
    auto ids = indexes->GetOffsetIndex(0);
    ASSERT_NE(ids, nullptr);
    ASSERT_GT(ids->page_locations().size(), 2);
    ASSERT_EQ(indexes->GetOffsetIndex(1), nullptr);
    ASSERT_OK_AND_ASSIGN(auto reader, ReadSelection(*file, selection, {0, 1}));
    ASSERT_OK_AND_ASSIGN(auto actual, reader->ToTable());
    ASSERT_OK(actual->ValidateFull());
    ::arrow::AssertTablesEqual(*expected, *actual, false);
  }
}

TEST(RowSelectionReader, ReadsOffsetIndexOncePerPhysicalRowGroup) {
  ASSERT_OK_AND_ASSIGN(auto input, SelectionTestTable()->SelectColumns({0, 4}));
  auto writer = WriterProperties::Builder()
                    .enable_write_page_index()
                    ->max_rows_per_page(1)
                    ->write_batch_size(1)
                    ->build();
  ASSERT_OK_AND_ASSIGN(auto buffer, WriteSelectionTable(input, writer));
  for (bool pre_buffer : {false, true}) {
    SCOPED_TRACE(pre_buffer);
    auto source = std::make_shared<::arrow::io::BufferReader>(buffer);
    std::shared_ptr<::arrow::io::TrackedRandomAccessFile> tracked =
        ::arrow::io::TrackedRandomAccessFile::Make(source.get());
    FileReaderBuilder builder;
    ASSERT_OK(builder.Open(tracked));
    ArrowReaderProperties props;
    props.set_pre_buffer(pre_buffer);
    props.set_batch_size(1);
    ASSERT_OK_AND_ASSIGN(auto file, builder.properties(props)->Build());
    auto metadata = file->parquet_reader()->metadata();
    const auto index_reads = [&](int group) {
      const auto offset = metadata->RowGroup(group)
                              ->ColumnChunk(0)
                              ->GetOffsetIndexLocation()
                              .value()
                              .offset;
      const auto& reads = tracked->get_read_ranges();
      return std::count_if(reads.begin(), reads.end(), [&](const auto& read) {
        return read.offset <= offset && offset < read.offset + read.length;
      });
    };
    tracked->ResetStats();
    // The three visits select file rows 6, 2 and 8, respectively.
    ASSERT_OK_AND_ASSIGN(auto reader,
                         file->GetRecordBatchReaderBuilder()
                             .WithRowGroups({1, 0, 1})
                             .WithRowSelection(SelectSlices({{1, 1}, {7, 1}, {13, 1}}))
                             .Build());
    ASSERT_OK_AND_ASSIGN(auto first, reader->Next());
    ASSERT_NE(first, nullptr);
    ASSERT_OK(first->ValidateFull());
    ASSERT_OK_AND_ASSIGN(auto first_table, Table::FromRecordBatches({first}));
    ::arrow::AssertTablesEqual(*input->Slice(6, 1), *first_table, false);
    EXPECT_EQ(index_reads(1), 1);
    EXPECT_EQ(index_reads(0), pre_buffer ? 1 : 0);

    ASSERT_OK_AND_ASSIGN(auto rest, reader->ToTable());
    ASSERT_OK(rest->ValidateFull());
    ASSERT_OK_AND_ASSIGN(auto expected, ::arrow::ConcatenateTables(
                                            {input->Slice(2, 1), input->Slice(8, 1)}));
    ::arrow::AssertTablesEqual(*expected, *rest, false);
    EXPECT_EQ(index_reads(0), 1);
    EXPECT_EQ(index_reads(1), 1);

    // A full visit does not need an index even if another visit is partial.
    tracked->ResetStats();
    ASSERT_OK_AND_ASSIGN(reader, file->GetRecordBatchReaderBuilder()
                                     .WithRowGroups({1, 1})
                                     .WithRowSelection(SelectSlices({{0, 5}, {8, 1}}))
                                     .Build());
    ASSERT_OK_AND_ASSIGN(first, reader->Next());
    ASSERT_NE(first, nullptr);
    ASSERT_OK(first->ValidateFull());
    EXPECT_EQ(index_reads(1), 0);
    ASSERT_OK_AND_ASSIGN(rest, reader->ToTable());
    ASSERT_OK(rest->ValidateFull());
    ASSERT_OK_AND_ASSIGN(
        expected, ::arrow::ConcatenateTables({input->Slice(6, 4), input->Slice(8, 1)}));
    ::arrow::AssertTablesEqual(*expected, *rest, false);
    EXPECT_EQ(index_reads(1), pre_buffer ? 0 : 1);
  }
}

TEST(RowSelectionReader, InconsistentPageRows) {
  ASSERT_OK_AND_ASSIGN(auto input, SelectionTestTable()->SelectColumns({0}));
  for (auto version : {ParquetDataPageVersion::V1, ParquetDataPageVersion::V2}) {
    auto writer = WriterProperties::Builder()
                      .enable_write_page_index()
                      ->max_rows_per_page(3)
                      ->write_batch_size(1)
                      ->data_page_version(version)
                      ->build();
    ASSERT_OK_AND_ASSIGN(auto buffer, WriteSelectionTable(input, writer));
    ASSERT_OK_AND_ASSIGN(auto original, OpenSelectionFile(buffer));
    auto group = original->parquet_reader()->metadata()->RowGroup(0);
    const auto location = group->ColumnChunk(0)->GetOffsetIndexLocation();
    ASSERT_TRUE(location.has_value());
    format::OffsetIndex index;
    ThriftDeserializer(default_reader_properties())
        .DeserializeMessage(buffer->data() + location->offset, location->length, &index);
    ASSERT_EQ(index.page_locations.size(), 2);
    ASSERT_EQ(index.page_locations[1].first_row_index, 3);
    for (int start : {0, 2}) {
      index.page_locations[1].first_row_index = start;
      ThriftSerializer serializer;
      auto bytes = serializer.SerializeToString(&index);
      ASSERT_EQ(bytes.size(), location->length);
      auto data = buffer->ToString();
      data.replace(location->offset, location->length, bytes);
      for (bool pre_buffer : {false, true}) {
        ArrowReaderProperties properties;
        properties.set_pre_buffer(pre_buffer);
        ASSERT_OK_AND_ASSIGN(
            auto file, OpenSelectionFile(::arrow::Buffer::FromString(data), properties));
        ASSERT_OK_AND_ASSIGN(auto reader,
                             ReadSelection(*file, SelectSlices({{2, 1}}), {0}));
        if (start == 0) {
          ASSERT_OK_AND_ASSIGN(auto result, reader->ToTable());
          ::arrow::AssertTablesEqual(*input->Slice(2, 1), *result, false);
        } else {
          auto result = reader->ToTable();
          EXPECT_TRUE(result.status().IsIOError())
              << (result.ok() ? (*result)->ToString() : result.status().ToString());
        }
      }
    }
  }
}

TEST(RowSelectionReader, ReadsOnlyProjectedOffsetIndex) {
  ASSERT_OK_AND_ASSIGN(auto input, SelectionTestTable()->SelectColumns({0, 1, 2}));
  auto writer_props = WriterProperties::Builder()
                          .enable_write_page_index()
                          ->max_rows_per_page(1)
                          ->write_batch_size(1)
                          ->build();
  ASSERT_OK_AND_ASSIGN(auto buffer, WriteSelectionTable(input, writer_props));
  auto source = std::make_shared<::arrow::io::BufferReader>(buffer);
  std::shared_ptr<::arrow::io::TrackedRandomAccessFile> tracked =
      ::arrow::io::TrackedRandomAccessFile::Make(source.get());
  FileReaderBuilder builder;
  ASSERT_OK(builder.Open(tracked));
  ASSERT_OK_AND_ASSIGN(auto file, builder.Build());
  const auto group = file->parquet_reader()->metadata()->RowGroup(0);
  tracked->ResetStats();
  ASSERT_OK_AND_ASSIGN(
      auto reader,
      ReadSelection(*file, RowSelection({RowSelector::Skip(1), RowSelector::Select(1)}),
                    {1}));
  ASSERT_OK_AND_ASSIGN(auto actual, reader->ToTable());
  ASSERT_OK(actual->ValidateFull());
  ASSERT_OK_AND_ASSIGN(auto projected, input->SelectColumns({1}));
  ::arrow::AssertTablesEqual(*projected->Slice(1, 1), *actual, false);
  const auto reads = tracked->get_read_ranges();
  for (int col = 0; col < group->num_columns(); ++col) {
    const auto location = group->ColumnChunk(col)->GetOffsetIndexLocation();
    ASSERT_TRUE(location.has_value());
    const bool touched = std::any_of(reads.begin(), reads.end(), [&](const auto& read) {
      return read.offset < location->offset + location->length &&
             location->offset < read.offset + read.length;
    });
    EXPECT_EQ(touched, col == 1) << "offset index for leaf " << col;
  }
}

TEST(RowSelectionReader, SparseSelectionReadBytes) {
  constexpr int kRows = 65536;
  constexpr int kRowsPerPage = 4096;
  std::shared_ptr<::arrow::Array> ids;
  ::arrow::ArrayFromVector<::arrow::Int32Type>(Iota(kRows), &ids);
  ASSERT_OK(ids->ValidateFull());
  auto input =
      Table::Make(::arrow::schema({::arrow::field("id", ::arrow::int32())}), {ids});
  auto sparse = SelectSlices({{5000, 1}, {60000, 1}});

  auto read_bytes = [&](const std::shared_ptr<::arrow::Buffer>& buffer,
                        const RowSelection& selection) -> Result<int64_t> {
    auto source = std::make_shared<::arrow::io::BufferReader>(buffer);
    std::shared_ptr<::arrow::io::TrackedRandomAccessFile> tracked =
        ::arrow::io::TrackedRandomAccessFile::Make(source.get());
    FileReaderBuilder builder;
    ARROW_RETURN_NOT_OK(builder.Open(tracked));
    ARROW_ASSIGN_OR_RAISE(auto file, builder.Build());
    // Count page-index and page reads after the file footer has been opened.
    tracked->ResetStats();
    ARROW_ASSIGN_OR_RAISE(auto reader, ReadSelection(*file, selection, {0}));
    ARROW_ASSIGN_OR_RAISE(auto actual, reader->ToTable());
    ARROW_RETURN_NOT_OK(actual->ValidateFull());
    ARROW_ASSIGN_OR_RAISE(auto expected, ExpectedSelection(input, selection));
    ::arrow::AssertTablesEqual(*expected, *actual, false);
    return tracked->bytes_read();
  };

  // Without an offset index the reader cannot tell which pages hold the selected
  // rows, so every page of the column chunk is read.
  for (bool page_index : {true, false}) {
    SCOPED_TRACE(page_index ? "offset index" : "no offset index");
    WriterProperties::Builder writer_props;
    writer_props.disable_dictionary()->max_rows_per_page(kRowsPerPage);
    if (page_index) {
      writer_props.enable_write_page_index();
    } else {
      writer_props.disable_write_page_index();
    }
    ASSERT_OK_AND_ASSIGN(auto sink, ::arrow::io::BufferOutputStream::Create());
    ASSERT_OK(WriteTable(*input, ::arrow::default_memory_pool(), sink, kRows,
                         writer_props.build()));
    ASSERT_OK_AND_ASSIGN(auto buffer, sink->Finish());
    ASSERT_OK_AND_ASSIGN(auto full_bytes,
                         read_bytes(buffer, RowSelection({RowSelector::Select(kRows)})));
    ASSERT_OK_AND_ASSIGN(auto sparse_bytes, read_bytes(buffer, sparse));
    const std::string prefix = page_index ? "indexed" : "unindexed";
    RecordProperty(prefix + "_full_read_bytes", std::to_string(full_bytes));
    RecordProperty(prefix + "_sparse_read_bytes", std::to_string(sparse_bytes));
    if (page_index) {
      // The two rows occupy two of sixteen pages. Allow for the offset index.
      EXPECT_LT(sparse_bytes * 4, full_bytes);
    } else {
      EXPECT_EQ(sparse_bytes, full_bytes);
    }
  }
}

TEST(RowSelectionReader, EmptyRowGroupsAndNestedProjection) {
  const auto input = SelectionTestTable();
  ASSERT_OK_AND_ASSIGN(auto sink, ::arrow::io::BufferOutputStream::Create());
  ASSERT_OK_AND_ASSIGN(
      auto writer,
      FileWriter::Open(*input->schema(), ::arrow::default_memory_pool(), sink));
  for (const auto& range :
       std::vector<IntervalRange>{{0, 0}, {0, 5}, {5, 0}, {5, 11}, {16, 0}}) {
    ASSERT_OK(writer->NewRowGroup());
    for (const auto& column : input->columns()) {
      ASSERT_OK(writer->WriteColumnChunk(column, range.length == 0 ? 0 : range.start,
                                         range.length));
    }
  }
  ASSERT_OK(writer->Close());
  ASSERT_OK_AND_ASSIGN(auto buffer, sink->Finish());
  ASSERT_OK_AND_ASSIGN(auto file, OpenSelectionFile(buffer));
  ASSERT_EQ(file->num_row_groups(), 5);
  // Leaf 6 is struct.b, a list, and leaf 8 is map.value.
  for (const auto& columns : std::vector<std::vector<int>>{{5, 6}, {6}, {7, 8}}) {
    ASSERT_OK_AND_ASSIGN(auto full, file->ReadTable(columns));
    auto selection = SelectSlices({{1, 2}, {4, 3}, {14, 2}});
    ASSERT_OK_AND_ASSIGN(auto reader, ReadSelection(*file, selection, columns));
    ASSERT_OK_AND_ASSIGN(auto result, reader->ToTable());
    ASSERT_OK_AND_ASSIGN(auto expected, ExpectedSelection(full, selection));
    ::arrow::AssertTablesEqual(*expected, *result, false);
  }
}

TEST(RowSelectionReader, DeltaEncodingsAndCompression) {
  ASSERT_OK_AND_ASSIGN(auto input, SelectionTestTable()->SelectColumns({0, 1, 2}));
  for (auto compression :
       {Compression::UNCOMPRESSED, Compression::SNAPPY, Compression::ZSTD}) {
    if (!::arrow::util::Codec::IsAvailable(compression)) continue;
    for (auto text_encoding :
         {Encoding::DELTA_BYTE_ARRAY, Encoding::DELTA_LENGTH_BYTE_ARRAY}) {
      SCOPED_TRACE(static_cast<int>(compression));
      SCOPED_TRACE(static_cast<int>(text_encoding));
      auto properties = WriterProperties::Builder()
                            .disable_dictionary()
                            ->encoding("id", Encoding::DELTA_BINARY_PACKED)
                            ->encoding("optional", Encoding::DELTA_BINARY_PACKED)
                            ->encoding("text", text_encoding)
                            ->compression(compression)
                            ->write_batch_size(1)
                            ->data_pagesize(32)
                            ->build();
      ASSERT_OK_AND_ASSIGN(auto buffer, WriteSelectionTable(input, properties));
      ASSERT_OK_AND_ASSIGN(auto file, OpenSelectionFile(buffer));
      auto selection = SelectSlices({{1, 2}, {4, 3}, {9, 1}, {12, 3}});
      ASSERT_OK_AND_ASSIGN(auto reader, ReadSelection(*file, selection, {0, 1, 2}));
      ASSERT_OK_AND_ASSIGN(auto result, reader->ToTable());
      ASSERT_OK_AND_ASSIGN(auto expected, ExpectedSelection(input, selection));
      ::arrow::AssertTablesEqual(*expected, *result, false);
    }
  }
}

TEST(RowSelectionReader, BinaryViewsRemainValidAfterAdvancing) {
  auto input = Table::Make(
      ::arrow::schema({::arrow::field("text", ::arrow::utf8())}),
      {ArrayFromJSON(
          ::arrow::utf8(),
          R"(["long value spanning multiple view bytes 0",null,"long value spanning multiple view bytes 2","long value spanning multiple view bytes 3","short","long value spanning multiple view bytes 5","long value spanning multiple view bytes 6",null,"long value spanning multiple view bytes 8","short","long value spanning multiple view bytes 10","long value spanning multiple view bytes 11"])")});
  ASSERT_OK_AND_ASSIGN(auto sink, ::arrow::io::BufferOutputStream::Create());
  auto properties = WriterProperties::Builder()
                        .disable_dictionary()
                        ->data_pagesize(32)
                        ->write_batch_size(1)
                        ->build();
  // Do not store an Arrow schema, so the reader's binary_type setting is used.
  ASSERT_OK(WriteTable(*input, ::arrow::default_memory_pool(), sink, 5, properties));
  ASSERT_OK_AND_ASSIGN(auto buffer, sink->Finish());
  ArrowReaderProperties reader_properties;
  reader_properties.set_binary_type(::arrow::Type::BINARY_VIEW);
  reader_properties.set_batch_size(2);
  ASSERT_OK_AND_ASSIGN(auto file, OpenSelectionFile(buffer, reader_properties));
  ASSERT_OK_AND_ASSIGN(auto full, file->ReadTable());
  ASSERT_EQ(full->field(0)->type()->id(), ::arrow::Type::STRING_VIEW);
  auto selection = SelectSlices({{0, 1}, {2, 2}, {5, 2}, {10, 2}});
  ASSERT_OK_AND_ASSIGN(auto reader, ReadSelection(*file, selection, {0}));
  ASSERT_OK_AND_ASSIGN(auto result, reader->ToTable());
  reader.reset();
  file.reset();
  ASSERT_OK(result->ValidateFull());
  ASSERT_OK_AND_ASSIGN(auto expected, ExpectedSelection(full, selection));
  ::arrow::AssertTablesEqual(*expected, *result, false);
}

#ifdef PARQUET_REQUIRE_ENCRYPTION
TEST(RowSelectionReader, EncryptedPages) {
  const ::arrow::util::SecureString key("0123456789012345");
  auto encryption = FileEncryptionProperties::Builder(key).build();
  auto properties = WriterProperties::Builder()
                        .encryption(encryption)
                        ->enable_write_page_index()
                        ->max_rows_per_page(1)
                        ->data_pagesize(32)
                        ->write_batch_size(1)
                        ->build();
  ASSERT_OK_AND_ASSIGN(auto buffer,
                       WriteSelectionTable(SelectionTestTable(), properties));
  ReaderProperties reader_properties;
  reader_properties.file_decryption_properties(
      FileDecryptionProperties::Builder().footer_key(key)->build());
  FileReaderBuilder builder;
  ASSERT_OK(builder.Open(std::make_shared<::arrow::io::BufferReader>(buffer),
                         reader_properties));
  ASSERT_OK_AND_ASSIGN(auto file, builder.Build());
  ASSERT_OK_AND_ASSIGN(auto full, file->ReadTable());
  // Gaps within a row group distinguish encrypted page ordinals from positions
  // in the filtered offset index.
  auto selection = SelectSlices({{1, 1}, {3, 1}, {6, 1}, {9, 2}, {12, 2}});
  ASSERT_OK_AND_ASSIGN(
      auto reader,
      ReadSelection(*file, selection,
                    Iota(file->parquet_reader()->metadata()->num_columns())));
  ASSERT_OK_AND_ASSIGN(auto result, reader->ToTable());
  ASSERT_OK(result->ValidateFull());
  ASSERT_OK_AND_ASSIGN(auto expected, ExpectedSelection(full, selection));
  ::arrow::AssertTablesEqual(*expected, *result, false);
}
#endif

}  // namespace
}  // namespace parquet::arrow
