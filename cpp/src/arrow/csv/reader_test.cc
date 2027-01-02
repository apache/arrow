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

#include "arrow/csv/reader.h"

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "arrow/array/array_dict.h"
#include "arrow/csv/options.h"
#include "arrow/csv/test_common.h"
#include "arrow/io/interfaces.h"
#include "arrow/io/memory.h"
#include "arrow/status.h"
#include "arrow/table.h"
#include "arrow/testing/future_util.h"
#include "arrow/testing/gtest_util.h"
#include "arrow/util/async_generator.h"
#include "arrow/util/checked_cast.h"
#include "arrow/util/future.h"
#include "arrow/util/thread_pool.h"

namespace arrow {
namespace csv {

TEST(ParseOptions, DelimiterLineEndings) {
  for (char c : {'\r', '\n'}) {
    auto options = ParseOptions::Defaults();
    options.delimiter = c;
    ASSERT_RAISES_WITH_MESSAGE(Invalid,
                               "Invalid: ParseOptions: delimiter cannot be \\r or \\n",
                               options.Validate());

    options.delimiter = ',';
    const std::string newline(1, c);
    for (const auto& delimiter : {newline + "||", "|" + newline + "|", "||" + newline}) {
      options.delimiter_string = delimiter;
      ASSERT_RAISES_WITH_MESSAGE(
          Invalid, "Invalid: ParseOptions: delimiter_string cannot contain \\r or \\n",
          options.Validate());
    }
  }
}

TEST(ParseOptions, DelimiterEscaping) {
  for (char escape_char : {'\\', '!'}) {
    auto options = ParseOptions::Defaults();
    options.escape_char = escape_char;
    options.delimiter = escape_char;
    ASSERT_OK(options.Validate());
    options.escaping = true;
    ASSERT_RAISES_WITH_MESSAGE(Invalid,
                               "Invalid: ParseOptions: delimiter cannot be the escape "
                               "character when escaping is enabled",
                               options.Validate());

    options.delimiter = ',';
    const std::string escape(1, escape_char);
    for (const auto& delimiter :
         {escape, escape + "||", "|" + escape + "|", "||" + escape}) {
      options.delimiter_string = delimiter;
      options.escaping = true;
      ASSERT_RAISES_WITH_MESSAGE(Invalid,
                                 "Invalid: ParseOptions: delimiter_string cannot contain "
                                 "the escape character when escaping is enabled",
                                 options.Validate());
      options.escaping = false;
      ASSERT_OK(options.Validate());
    }
  }
}

TEST(ParseOptions, DelimiterQuoting) {
  for (char quote_char : {'"', '\''}) {
    auto options = ParseOptions::Defaults();
    options.quote_char = quote_char;
    options.delimiter = quote_char;
    ASSERT_RAISES_WITH_MESSAGE(Invalid,
                               "Invalid: ParseOptions: delimiter cannot contain the "
                               "quote character when quoting is enabled",
                               options.Validate());
    options.quoting = false;
    ASSERT_OK(options.Validate());

    options.delimiter = ',';
    const std::string quote(1, quote_char);
    for (const auto& delimiter : {quote, quote + "||", "|" + quote + "|", "||" + quote}) {
      options.delimiter_string = delimiter;
      options.quoting = true;
      ASSERT_RAISES_WITH_MESSAGE(Invalid,
                                 "Invalid: ParseOptions: delimiter cannot contain the "
                                 "quote character when quoting is enabled",
                                 options.Validate());
      options.quoting = false;
      ASSERT_OK(options.Validate());
    }
  }
}

TEST(ParseOptions, DelimiterStringOverridesDelimiter) {
  auto options = ParseOptions::Defaults();
  options.delimiter_string = "||";
  options.escaping = true;
  for (char delimiter : {'\r', '\n', options.escape_char, options.quote_char}) {
    options.delimiter = delimiter;
    ASSERT_OK(options.Validate());
  }
}

// Allows the streaming reader to be used in tests that expect a table reader
class StreamingReaderAsTableReader : public TableReader {
 public:
  explicit StreamingReaderAsTableReader(std::shared_ptr<StreamingReader> reader)
      : reader_(std::move(reader)) {}
  virtual ~StreamingReaderAsTableReader() = default;
  virtual Result<std::shared_ptr<Table>> Read() {
    ARROW_ASSIGN_OR_RAISE(auto table, reader_->ToTable());
    return table;
  }
  virtual Future<std::shared_ptr<Table>> ReadAsync() {
    auto reader = reader_;
    AsyncGenerator<std::shared_ptr<RecordBatch>> gen = [reader] {
      return reader->ReadNextAsync();
    };
    return CollectAsyncGenerator(std::move(gen))
        .Then([](const RecordBatchVector& batches) {
          return Table::FromRecordBatches(batches);
        });
  }

 private:
  std::shared_ptr<StreamingReader> reader_;
};

using TableReaderFactory = std::function<Result<std::shared_ptr<TableReader>>(
    std::shared_ptr<io::InputStream>, ParseOptions, std::optional<int32_t> block_size)>;
using StreamingReaderFactory = std::function<Result<std::shared_ptr<StreamingReader>>(
    std::shared_ptr<io::InputStream>)>;

void TestEmptyTable(TableReaderFactory reader_factory) {
  auto empty_buffer = std::make_shared<Buffer>("");
  auto empty_input = std::make_shared<io::BufferReader>(empty_buffer);
  auto maybe_reader =
      reader_factory(empty_input, ParseOptions::Defaults(), /*block_size=*/{});
  // Streaming reader fails on open, table readers fail on first read
  if (maybe_reader.ok()) {
    ASSERT_FINISHES_AND_RAISES(Invalid, (*maybe_reader)->ReadAsync());
  } else {
    ASSERT_TRUE(maybe_reader.status().IsInvalid());
  }
}

void TestHeaderOnly(TableReaderFactory reader_factory) {
  auto header_only_buffer = std::make_shared<Buffer>("a,b,c\n");
  auto input = std::make_shared<io::BufferReader>(header_only_buffer);
  ASSERT_OK_AND_ASSIGN(
      auto reader, reader_factory(input, ParseOptions::Defaults(), /*block_size=*/{}));
  ASSERT_FINISHES_OK_AND_ASSIGN(auto table, reader->ReadAsync());
  ASSERT_EQ(table->schema()->num_fields(), 3);
  ASSERT_EQ(table->num_rows(), 0);
}

void TestHeaderOnlyStreaming(StreamingReaderFactory reader_factory) {
  auto header_only_buffer = std::make_shared<Buffer>("a,b,c\n");
  auto input = std::make_shared<io::BufferReader>(header_only_buffer);
  ASSERT_OK_AND_ASSIGN(auto reader, reader_factory(input));
  std::shared_ptr<RecordBatch> next_batch;
  ASSERT_OK(reader->ReadNext(&next_batch));
  ASSERT_EQ(next_batch, nullptr);
}

void TestStraddling(TableReaderFactory reader_factory) {
  // The largest line is 25 bytes, it is surrounded by many valid lines
  constexpr std::string_view kData =
      "a,b\n1,2\n3,4\n5,6\n7,8\n111111111111,22222222222\n1,2\n3,4\n5,6\n7,8\n";
  constexpr int kHeaderLineLen = 4;
  constexpr int kLargestLineLen = 25;

  auto data = std::make_shared<Buffer>(kData);
  auto input = std::make_shared<io::BufferReader>(data);
  // Sanity check that a large enough block size reads the data successfully
  ASSERT_OK_AND_ASSIGN(
      auto reader, reader_factory(input, ParseOptions::Defaults(), /*block_size=*/{}));
  ASSERT_FINISHES_OK(reader->ReadAsync());

  for (int block_size = kHeaderLineLen; block_size < kLargestLineLen / 2; ++block_size) {
    input = std::make_shared<io::BufferReader>(data);
    ASSERT_OK_AND_ASSIGN(auto reader,
                         reader_factory(input, ParseOptions::Defaults(), block_size));
    ASSERT_FINISHES_AND_RAISES(Invalid, reader->ReadAsync());
    reader.reset();
  }
  // This could deadlock in the TableReader destructor if it is not able to recover
  // gracefully after an error (GH-48741). Alternatively, the destructor could
  // deadlock at process shutdown when the thread pool is reaped.
  internal::GetCpuThreadPool()->WaitForIdle();
}

void TestStraddlingCRLF(TableReaderFactory reader_factory) {
  // GH-51368: when a CRLF straddles two blocks, the LF must be skipped if the CRLF is
  // a line ending, and preserved if it is part of a quoted value.
  constexpr std::string_view kData =
      "aaaa,bbbb\r\n1,\"x\r\ny\"\r\n2,\"z\r\"\r\n3,\"\r\n\"\r\n4,w\r\n";
  constexpr int kMinBlockSize = 10;

  auto expected =
      TableFromJSON(schema({field("aaaa", int64()), field("bbbb", utf8())}),
                    {R"([[1, "x\r\ny"], [2, "z\r"], [3, "\r\n"], [4, "w"]])"});
  auto parse_options = ParseOptions::Defaults();
  parse_options.newlines_in_values = true;
  // Make sure that a line ending's LF isn't parsed as an additional empty line
  parse_options.ignore_empty_lines = false;

  // The smallest block size splits the header's CRLF
  for (int block_size = kMinBlockSize; block_size <= static_cast<int>(kData.size());
       ++block_size) {
    ARROW_SCOPED_TRACE("block_size = ", block_size);
    auto input = std::make_shared<io::BufferReader>(std::make_shared<Buffer>(kData));
    ASSERT_OK_AND_ASSIGN(auto reader, reader_factory(input, parse_options, block_size));
    ASSERT_FINISHES_OK_AND_ASSIGN(auto table, reader->ReadAsync());
    AssertTablesEqual(*expected, *table, /*same_chunk_layout=*/false);
  }
}

void StressTableReader(TableReaderFactory reader_factory) {
#ifdef ARROW_VALGRIND
  const int NTASKS = 10;
  const int NROWS = 100;
#else
  const int NTASKS = 100;
  const int NROWS = 1000;
#endif
  ASSERT_OK_AND_ASSIGN(auto table_buffer, MakeSampleCsvBuffer(NROWS));

  std::vector<Future<std::shared_ptr<Table>>> task_futures(NTASKS);
  for (int i = 0; i < NTASKS; i++) {
    auto input = std::make_shared<io::BufferReader>(table_buffer);
    ASSERT_OK_AND_ASSIGN(
        auto reader, reader_factory(input, ParseOptions::Defaults(), /*block_size=*/{}));
    task_futures[i] = reader->ReadAsync();
  }
  auto combined_future = All(task_futures);
  combined_future.Wait();

  ASSERT_OK_AND_ASSIGN(std::vector<Result<std::shared_ptr<Table>>> results,
                       combined_future.result());
  for (auto&& result : results) {
    ASSERT_OK_AND_ASSIGN(auto table, result);
    ASSERT_EQ(NROWS, table->num_rows());
  }
}

void StressInvalidTableReader(TableReaderFactory reader_factory) {
#ifdef ARROW_VALGRIND
  const int NTASKS = 10;
  const int NROWS = 100;
#else
  const int NTASKS = 100;
  const int NROWS = 1000;
#endif
  ASSERT_OK_AND_ASSIGN(auto table_buffer, MakeSampleCsvBuffer(NROWS, [=](size_t row_num) {
                         return row_num != NROWS / 2;
                       }));

  std::vector<Future<std::shared_ptr<Table>>> task_futures(NTASKS);
  for (int i = 0; i < NTASKS; i++) {
    auto input = std::make_shared<io::BufferReader>(table_buffer);
    ASSERT_OK_AND_ASSIGN(
        auto reader, reader_factory(input, ParseOptions::Defaults(), /*block_size=*/{}));
    task_futures[i] = reader->ReadAsync();
  }
  auto combined_future = All(task_futures);
  combined_future.Wait();

  ASSERT_OK_AND_ASSIGN(std::vector<Result<std::shared_ptr<Table>>> results,
                       combined_future.result());
  for (auto&& result : results) {
    ASSERT_RAISES(Invalid, result);
  }
}

void TestNestedParallelism(std::shared_ptr<internal::ThreadPool> thread_pool,
                           TableReaderFactory reader_factory) {
  const int NROWS = 1000;
  ASSERT_OK_AND_ASSIGN(auto table_buffer, MakeSampleCsvBuffer(NROWS));
  auto input = std::make_shared<io::BufferReader>(table_buffer);
  ASSERT_OK_AND_ASSIGN(
      auto reader, reader_factory(input, ParseOptions::Defaults(), /*block_size=*/{}));

  Future<std::shared_ptr<Table>> table_future;

  auto read_task = [&reader, &table_future]() mutable {
    table_future = reader->ReadAsync();
    return Status::OK();
  };
  ASSERT_OK_AND_ASSIGN(auto future, thread_pool->Submit(read_task));

  ASSERT_FINISHES_OK(future);
  ASSERT_FINISHES_OK_AND_ASSIGN(auto table, table_future);
  ASSERT_EQ(table->num_rows(), NROWS);
}

void TestInvalidRowsSkipped(TableReaderFactory reader_factory, bool async) {
  const int NROWS = 1000;
  const int INVALID_EVERY = 20;
  const int NINVALID = 50;

  auto opts = ParseOptions::Defaults();
  std::atomic<int> num_invalid_rows(0);
  opts.invalid_row_handler = [&](const InvalidRow& row) {
    auto cur_invalid_rows = ++num_invalid_rows;
    if (async) {
      // Row numbers are not counted in batches during async processing
      EXPECT_EQ(-1, row.number);
    } else {
      // actual data starts at row #2 in the CSV "file"
      EXPECT_EQ(cur_invalid_rows * INVALID_EVERY + 1, row.number);
    }
    return InvalidRowResult::Skip;
  };

  ASSERT_OK_AND_ASSIGN(auto table_buffer, MakeSampleCsvBuffer(NROWS, [=](size_t row_num) {
                         // row_num is 0-based
                         return (row_num + 1) % static_cast<size_t>(INVALID_EVERY) != 0;
                       }));
  auto input = std::make_shared<io::BufferReader>(table_buffer);
  ASSERT_OK_AND_ASSIGN(auto reader,
                       reader_factory(input, std::move(opts), /*block_size=*/{}));
  ASSERT_OK_AND_ASSIGN(auto table, reader->Read());
  ASSERT_EQ(NROWS - NINVALID, table->num_rows());
  ASSERT_EQ(NINVALID, num_invalid_rows);
}

TableReaderFactory MakeSerialFactory() {
  return [](std::shared_ptr<io::InputStream> input_stream, ParseOptions parse_options,
            std::optional<int32_t> block_size) {
    auto read_options = ReadOptions::Defaults();
    read_options.block_size = block_size.value_or(1 << 10);
    read_options.use_threads = false;
    return TableReader::Make(io::default_io_context(), input_stream, read_options,
                             std::move(parse_options), ConvertOptions::Defaults());
  };
}

TEST(SerialReaderTests, Empty) { TestEmptyTable(MakeSerialFactory()); }
TEST(SerialReaderTests, HeaderOnly) { TestHeaderOnly(MakeSerialFactory()); }
TEST(SerialReaderTests, Straddling) { TestStraddling(MakeSerialFactory()); }
TEST(SerialReaderTests, StraddlingCRLF) { TestStraddlingCRLF(MakeSerialFactory()); }
TEST(SerialReaderTests, Stress) { StressTableReader(MakeSerialFactory()); }
TEST(SerialReaderTests, StressInvalid) { StressInvalidTableReader(MakeSerialFactory()); }
TEST(SerialReaderTests, NestedParallelism) {
  ASSERT_OK_AND_ASSIGN(auto thread_pool, internal::ThreadPool::Make(1));
  TestNestedParallelism(thread_pool, MakeSerialFactory());
}
TEST(SerialReaderTests, InvalidRowsSkipped) {
  TestInvalidRowsSkipped(MakeSerialFactory(), /*async=*/false);
}

Result<TableReaderFactory> MakeAsyncFactory(
    std::shared_ptr<internal::ThreadPool> thread_pool = nullptr) {
  if (!thread_pool) {
    ARROW_ASSIGN_OR_RAISE(thread_pool, internal::ThreadPool::Make(1));
  }
  return [thread_pool](
             std::shared_ptr<io::InputStream> input_stream, ParseOptions parse_options,
             std::optional<int32_t> block_size) -> Result<std::shared_ptr<TableReader>> {
    ReadOptions read_options = ReadOptions::Defaults();
    read_options.use_threads = true;
    read_options.block_size = block_size.value_or(1 << 10);
    auto table_reader =
        TableReader::Make(io::IOContext(thread_pool.get()), input_stream, read_options,
                          std::move(parse_options), ConvertOptions::Defaults());
    return table_reader;
  };
}

TEST(AsyncReaderTests, Empty) {
  ASSERT_OK_AND_ASSIGN(auto table_factory, MakeAsyncFactory());
  TestEmptyTable(table_factory);
}
TEST(AsyncReaderTests, HeaderOnly) {
  ASSERT_OK_AND_ASSIGN(auto table_factory, MakeAsyncFactory());
  TestHeaderOnly(table_factory);
}
TEST(AsyncReaderTests, Straddling) {
  ASSERT_OK_AND_ASSIGN(auto table_factory, MakeAsyncFactory());
  TestStraddling(table_factory);
}
TEST(AsyncReaderTests, StraddlingCRLF) {
  ASSERT_OK_AND_ASSIGN(auto table_factory, MakeAsyncFactory());
  TestStraddlingCRLF(table_factory);
}
TEST(AsyncReaderTests, Stress) {
  ASSERT_OK_AND_ASSIGN(auto table_factory, MakeAsyncFactory());
  StressTableReader(table_factory);
}
TEST(AsyncReaderTests, StressInvalid) {
  ASSERT_OK_AND_ASSIGN(auto table_factory, MakeAsyncFactory());
  StressInvalidTableReader(table_factory);
}
TEST(AsyncReaderTests, NestedParallelism) {
  ASSERT_OK_AND_ASSIGN(auto thread_pool, internal::ThreadPool::Make(1));
  ASSERT_OK_AND_ASSIGN(auto table_factory, MakeAsyncFactory(thread_pool));
  TestNestedParallelism(thread_pool, table_factory);
}
TEST(AsyncReaderTests, InvalidRowsSkipped) {
  ASSERT_OK_AND_ASSIGN(auto table_factory, MakeAsyncFactory());
  TestInvalidRowsSkipped(table_factory, /*async=*/true);
}

TableReaderFactory MakeStreamingFactory(bool use_threads = true) {
  return [use_threads](
             std::shared_ptr<io::InputStream> input_stream, ParseOptions parse_options,
             std::optional<int32_t> block_size) -> Result<std::shared_ptr<TableReader>> {
    auto read_options = ReadOptions::Defaults();
    read_options.block_size = block_size.value_or(1 << 10);
    read_options.use_threads = use_threads;
    ARROW_ASSIGN_OR_RAISE(
        auto streaming_reader,
        StreamingReader::Make(io::default_io_context(), input_stream, read_options,
                              std::move(parse_options), ConvertOptions::Defaults()));
    return std::make_shared<StreamingReaderAsTableReader>(std::move(streaming_reader));
  };
}

Result<StreamingReaderFactory> MakeStreamingReaderFactory() {
  return [](std::shared_ptr<io::InputStream> input_stream)
             -> Result<std::shared_ptr<StreamingReader>> {
    auto read_options = ReadOptions::Defaults();
    read_options.block_size = 1 << 10;
    read_options.use_threads = true;
    return StreamingReader::Make(io::default_io_context(), input_stream, read_options,
                                 ParseOptions::Defaults(), ConvertOptions::Defaults());
  };
}

TEST(StreamingReaderTests, Empty) { TestEmptyTable(MakeStreamingFactory()); }
TEST(StreamingReaderTests, HeaderOnly) {
  ASSERT_OK_AND_ASSIGN(auto table_factory, MakeStreamingReaderFactory());
  TestHeaderOnlyStreaming(table_factory);
}
TEST(StreamingReaderTests, Straddling) { TestStraddling(MakeStreamingFactory()); }
TEST(StreamingReaderTests, StraddlingCRLF) { TestStraddlingCRLF(MakeStreamingFactory()); }
TEST(StreamingReaderTests, Stress) { StressTableReader(MakeStreamingFactory()); }
TEST(StreamingReaderTests, StressInvalid) {
  StressInvalidTableReader(MakeStreamingFactory());
}
TEST(StreamingReaderTests, NestedParallelism) {
  ASSERT_OK_AND_ASSIGN(auto thread_pool, internal::ThreadPool::Make(1));
  TestNestedParallelism(thread_pool, MakeStreamingFactory());
}
TEST(StreamingReaderTests, InvalidRowsSkipped) {
  TestInvalidRowsSkipped(MakeStreamingFactory(/*use_threads=*/false), /*async=*/false);
}
TEST(StreamingReaderTests, InvalidRowsSkippedAsync) {
  if (internal::GetCpuThreadPool()->GetCapacity() < 2) {
    GTEST_SKIP() << "Test requires at least 2 threads";
  }
  TestInvalidRowsSkipped(MakeStreamingFactory(), /*async=*/true);
}

void TestLineEndingsAtBlockBoundaries(TableReaderFactory reader_factory) {
  auto parse_options = ParseOptions::Defaults();
  parse_options.ignore_empty_lines = false;
  parse_options.newlines_in_values = true;
  auto check = [&](const std::string& data, int32_t block_size,
                   const std::shared_ptr<Table>& expected) {
    SCOPED_TRACE(data);
    auto input = std::make_shared<io::BufferReader>(std::make_shared<Buffer>(data));
    ASSERT_OK_AND_ASSIGN(auto reader, reader_factory(input, parse_options, block_size));
    ASSERT_FINISHES_OK_AND_ASSIGN(auto table, reader->ReadAsync());
    AssertTablesEqual(*expected, *table, /*same_chunk_layout=*/false);
  };

  auto expected = TableFromJSON(schema({field("a", int64()), field("b", utf8())}),
                                {R"([[1, "x"], [2, "y"], [333, "z"]])"});
  std::vector<std::string> cases = {"a,b\n1,x\n2,y\n333,z\r"};
  for (const auto& newline :
       {std::string("\r"), std::string("\n"), std::string("\r\n")}) {
    auto data =
        std::string("a,b") + newline + "1,x" + newline + "2,y" + newline + "333,z";
    cases.push_back(data);
    cases.push_back(data + newline);
  }
  for (const auto& data : cases) {
    check(data, 8, expected);
  }

  const std::vector<std::pair<std::string, std::string>> embedded = {
      {"\r", R"([[1, "x\ry"], [2, "z"]])"},
      {"\n", R"([[1, "x\ny"], [2, "z"]])"},
      {"\r\n", R"([[1, "x\r\ny"], [2, "z"]])"}};
  for (const auto& newline :
       {std::string("\r"), std::string("\n"), std::string("\r\n")}) {
    for (const auto& [inner, json] : embedded) {
      auto quoted_expected =
          TableFromJSON(schema({field("a", int64()), field("b", utf8())}), {json});
      auto data =
          std::string("a,b") + newline + "1,\"x" + inner + "y\"" + newline + "2,z";
      check(data, 10, quoted_expected);
      check(data + newline, 10, quoted_expected);
    }
  }

  auto header_expected =
      TableFromJSON(schema({field("a", int64()), field("b", int64())}), {R"([[1, 2]])"});
  check("a,b\r1,2\r", 4, header_expected);
}

TEST(SerialReaderTests, LineEndingsAtBlockBoundaries) {
  TestLineEndingsAtBlockBoundaries(MakeSerialFactory());
}
TEST(AsyncReaderTests, LineEndingsAtBlockBoundaries) {
  ASSERT_OK_AND_ASSIGN(auto table_factory, MakeAsyncFactory());
  TestLineEndingsAtBlockBoundaries(table_factory);
}
TEST(StreamingReaderTests, LineEndingsAtBlockBoundaries) {
  TestLineEndingsAtBlockBoundaries(MakeStreamingFactory());
}

TEST(StreamingReaderTests, BytesRead) {
  ASSERT_OK_AND_ASSIGN(auto thread_pool, internal::ThreadPool::Make(1));
  auto table_buffer =
      std::make_shared<Buffer>("a,b,c\n123,456,789\n101,112,131\n415,161,718\n");

  // Basic read without any skips and small block size
  {
    auto input = std::make_shared<io::BufferReader>(table_buffer);

    auto read_options = ReadOptions::Defaults();
    read_options.block_size = 20;
    read_options.use_threads = false;
    ASSERT_OK_AND_ASSIGN(
        auto streaming_reader,
        StreamingReader::Make(io::default_io_context(), input, read_options,
                              ParseOptions::Defaults(), ConvertOptions::Defaults()));
    std::shared_ptr<RecordBatch> batch;
    int64_t bytes = 6;  // Size of header (counted during StreamingReader::Make)
    do {
      ASSERT_EQ(bytes, streaming_reader->bytes_read());
      ASSERT_OK(streaming_reader->ReadNext(&batch));
      bytes += 12;  // Add size of each row
    } while (bytes <= 42);
    ASSERT_EQ(42, streaming_reader->bytes_read());
    ASSERT_EQ(batch.get(), nullptr);
  }

  // Interaction of skip_rows and bytes_read()
  {
    auto input = std::make_shared<io::BufferReader>(table_buffer);

    auto read_options = ReadOptions::Defaults();
    read_options.skip_rows = 1;
    read_options.block_size = 32;
    ASSERT_OK_AND_ASSIGN(
        auto streaming_reader,
        StreamingReader::Make(io::default_io_context(), input, read_options,
                              ParseOptions::Defaults(), ConvertOptions::Defaults()));
    std::shared_ptr<RecordBatch> batch;
    // The header (6 bytes) and first skipped row (12 bytes) are counted during
    // StreamingReader::Make
    ASSERT_EQ(18, streaming_reader->bytes_read());
    ASSERT_OK(streaming_reader->ReadNext(&batch));
    ASSERT_NE(batch.get(), nullptr);
    ASSERT_EQ(30, streaming_reader->bytes_read());
    ASSERT_OK(streaming_reader->ReadNext(&batch));
    ASSERT_NE(batch.get(), nullptr);
    ASSERT_EQ(42, streaming_reader->bytes_read());
    ASSERT_OK(streaming_reader->ReadNext(&batch));
    ASSERT_EQ(batch.get(), nullptr);
  }

  // Interaction of skip_rows_after_names and bytes_read()
  {
    auto input = std::make_shared<io::BufferReader>(table_buffer);

    auto read_options = ReadOptions::Defaults();
    read_options.block_size = 32;
    read_options.skip_rows_after_names = 1;

    ASSERT_OK_AND_ASSIGN(
        auto streaming_reader,
        StreamingReader::Make(io::default_io_context(), input, read_options,
                              ParseOptions::Defaults(), ConvertOptions::Defaults()));
    std::shared_ptr<RecordBatch> batch;

    // The header is read as part of StreamingReader::Make
    ASSERT_EQ(6, streaming_reader->bytes_read());
    ASSERT_OK(streaming_reader->ReadNext(&batch));
    ASSERT_NE(batch.get(), nullptr);
    // Next the skipped batch (12 bytes) and 1 row (12 bytes)
    ASSERT_EQ(30, streaming_reader->bytes_read());
    ASSERT_OK(streaming_reader->ReadNext(&batch));
    ASSERT_NE(batch.get(), nullptr);
    ASSERT_EQ(42, streaming_reader->bytes_read());
    ASSERT_OK(streaming_reader->ReadNext(&batch));
    ASSERT_EQ(batch.get(), nullptr);
  }
}

TEST(StreamingReaderTests, SkipMultipleEmptyBlocksAtStart) {
  ASSERT_OK_AND_ASSIGN(auto thread_pool, internal::ThreadPool::Make(1));
  auto table_buffer = std::make_shared<Buffer>(
      "aaa,bbb,ccc\n123,456,789\n101,112,131\n415,161,718\n192,021,222\n324,252,627\n"
      "282,930,313\n233,343,536\n");

  auto input = std::make_shared<io::BufferReader>(table_buffer);

  auto read_options = ReadOptions::Defaults();
  read_options.block_size = 34;
  read_options.skip_rows_after_names = 6;

  ASSERT_OK_AND_ASSIGN(
      auto streaming_reader,
      StreamingReader::Make(io::default_io_context(), input, read_options,
                            ParseOptions::Defaults(), ConvertOptions::Defaults()));
  std::shared_ptr<RecordBatch> batch;
  ASSERT_EQ(12, streaming_reader->bytes_read());

  // The first batch should have the one and only row in it
  ASSERT_OK(streaming_reader->ReadNext(&batch));
  ASSERT_NE(nullptr, batch.get());
  ASSERT_EQ(1, batch->num_rows());
  ASSERT_EQ(96, streaming_reader->bytes_read());

  auto expected_schema =
      schema({field("aaa", int64()), field("bbb", int64()), field("ccc", int64())});
  AssertSchemaEqual(expected_schema, streaming_reader->schema());
  auto expected_batch = RecordBatchFromJSON(expected_schema, "[[233,343,536]]");
  ASSERT_TRUE(expected_batch->Equals(*batch));

  ASSERT_OK(streaming_reader->ReadNext(&batch));
  ASSERT_EQ(nullptr, batch.get());
}

TEST(CountRowsAsync, Basics) {
  constexpr int NROWS = 4096;
  ASSERT_OK_AND_ASSIGN(auto table_buffer, MakeSampleCsvBuffer(NROWS));
  {
    auto reader = std::make_shared<io::BufferReader>(table_buffer);
    auto read_options = ReadOptions::Defaults();
    auto parse_options = ParseOptions::Defaults();
    ASSERT_FINISHES_OK_AND_EQ(
        NROWS, CountRowsAsync(io::default_io_context(), reader,
                              internal::GetCpuThreadPool(), read_options, parse_options));
  }
  {
    auto reader = std::make_shared<io::BufferReader>(table_buffer);
    auto read_options = ReadOptions::Defaults();
    read_options.skip_rows = 20;
    auto parse_options = ParseOptions::Defaults();
    ASSERT_FINISHES_OK_AND_EQ(NROWS - 20, CountRowsAsync(io::default_io_context(), reader,
                                                         internal::GetCpuThreadPool(),
                                                         read_options, parse_options));
  }
  {
    auto reader = std::make_shared<io::BufferReader>(table_buffer);
    auto read_options = ReadOptions::Defaults();
    read_options.autogenerate_column_names = true;
    auto parse_options = ParseOptions::Defaults();
    ASSERT_FINISHES_OK_AND_EQ(NROWS + 1, CountRowsAsync(io::default_io_context(), reader,
                                                        internal::GetCpuThreadPool(),
                                                        read_options, parse_options));
  }
  {
    auto reader = std::make_shared<io::BufferReader>(table_buffer);
    auto read_options = ReadOptions::Defaults();
    read_options.block_size = 1024;
    auto parse_options = ParseOptions::Defaults();
    ASSERT_FINISHES_OK_AND_EQ(
        NROWS, CountRowsAsync(io::default_io_context(), reader,
                              internal::GetCpuThreadPool(), read_options, parse_options));
  }
}

TEST(CountRowsAsync, Errors) {
  ASSERT_OK_AND_ASSIGN(auto table_buffer, MakeSampleCsvBuffer(4096, [](size_t row_num) {
                         return row_num != 2048;
                       }));
  auto reader = std::make_shared<io::BufferReader>(table_buffer);
  auto read_options = ReadOptions::Defaults();
  auto parse_options = ParseOptions::Defaults();
  ASSERT_FINISHES_AND_RAISES(
      Invalid, CountRowsAsync(io::default_io_context(), reader,
                              internal::GetCpuThreadPool(), read_options, parse_options));
}

TEST(ReaderTests, DefaultColumnTypePartialDefault) {
  auto table_buffer = std::make_shared<Buffer>(
      "id,name,value,date\n"
      "0000101,apple,0003.1400,2024-01-15\n"
      "00102,banana,001.6180,2024-02-20\n"
      "0003,cherry,02.71800,2024-03-25\n");

  auto input = std::make_shared<io::BufferReader>(table_buffer);
  auto read_options = ReadOptions::Defaults();
  auto parse_options = ParseOptions::Defaults();
  auto convert_options = ConvertOptions::Defaults();
  convert_options.column_types["id"] = int64();
  convert_options.default_column_type = utf8();

  ASSERT_OK_AND_ASSIGN(auto reader,
                       TableReader::Make(io::default_io_context(), input, read_options,
                                         parse_options, convert_options));
  ASSERT_OK_AND_ASSIGN(auto table, reader->Read());

  auto expected_schema = schema({field("id", int64()), field("name", utf8()),
                                 field("value", utf8()), field("date", utf8())});
  AssertSchemaEqual(expected_schema, table->schema());

  auto expected_table = TableFromJSON(
      expected_schema,
      {R"([{"id":101, "name":"apple",  "value":"0003.1400", "date":"2024-01-15"},
            {"id":102, "name":"banana", "value":"001.6180", "date":"2024-02-20"},
            {"id":3,   "name":"cherry", "value":"02.71800", "date":"2024-03-25"}])"});
  ASSERT_TRUE(table->Equals(*expected_table));
}

TEST(ReaderTests, DefaultColumnTypeForcesTypedColumns) {
  auto table_buffer = std::make_shared<Buffer>(
      "id,amount,code\n"
      "0000404,000045.6700,001\n"
      "0000505,000000.10,010\n");

  auto input = std::make_shared<io::BufferReader>(table_buffer);
  auto read_options = ReadOptions::Defaults();
  auto parse_options = ParseOptions::Defaults();
  auto convert_options = ConvertOptions::Defaults();
  convert_options.default_column_type = utf8();

  ASSERT_OK_AND_ASSIGN(auto reader,
                       TableReader::Make(io::default_io_context(), input, read_options,
                                         parse_options, convert_options));
  ASSERT_OK_AND_ASSIGN(auto table, reader->Read());

  auto expected_schema =
      schema({field("id", utf8()), field("amount", utf8()), field("code", utf8())});
  AssertSchemaEqual(expected_schema, table->schema());

  auto expected_table = TableFromJSON(
      expected_schema, {R"([{"id":"0000404", "amount":"000045.6700", "code":"001"},
            {"id":"0000505", "amount":"000000.10", "code":"010"}])"});
  ASSERT_TRUE(table->Equals(*expected_table));
}

TEST(ReaderTests, DefaultColumnTypeAllStringsNoHeader) {
  // Input without header; autogenerate column names and default all to strings
  auto table_buffer = std::make_shared<Buffer>("AB|000388907|000045.6700\n");

  auto input = std::make_shared<io::BufferReader>(table_buffer);
  auto read_options = ReadOptions::Defaults();
  read_options.autogenerate_column_names = true;  // treat first row as data
  auto parse_options = ParseOptions::Defaults();
  parse_options.delimiter = '|';
  auto convert_options = ConvertOptions::Defaults();
  convert_options.default_column_type = utf8();

  ASSERT_OK_AND_ASSIGN(auto reader,
                       TableReader::Make(io::default_io_context(), input, read_options,
                                         parse_options, convert_options));
  ASSERT_OK_AND_ASSIGN(auto table, reader->Read());

  auto expected_schema =
      schema({field("f0", utf8()), field("f1", utf8()), field("f2", utf8())});
  AssertSchemaEqual(expected_schema, table->schema());

  auto expected_table = TableFromJSON(expected_schema, {R"([{
        "f0":"AB",
        "f1":"000388907",
        "f2":"000045.6700"
      }])"});
  ASSERT_TRUE(table->Equals(*expected_table));
}

TEST(ReaderTests, MultiDelimiter) {
  auto input =
      std::make_shared<io::BufferReader>(std::make_shared<Buffer>("a||b||c\n1||2||3\n"));
  auto read_options = ReadOptions::Defaults();
  read_options.block_size = 8;
  auto parse_options = ParseOptions::Defaults();
  parse_options.delimiter_string = "||";
  auto convert_options = ConvertOptions::Defaults();
  convert_options.default_column_type = utf8();

  ASSERT_OK_AND_ASSIGN(auto reader,
                       TableReader::Make(io::default_io_context(), input, read_options,
                                         parse_options, convert_options));
  ASSERT_OK_AND_ASSIGN(auto table, reader->Read());

  auto expected_schema =
      schema({field("a", utf8()), field("b", utf8()), field("c", utf8())});
  auto expected_table =
      TableFromJSON(expected_schema, {R"([{"a":"1", "b":"2", "c":"3"}])"});
  ASSERT_TRUE(table->Equals(*expected_table));
}

TEST(ReaderTests, ShortRows) {
  auto input =
      std::make_shared<io::BufferReader>(std::make_shared<Buffer>("a,b,c\n1,2\n3,,"));
  auto read_options = ReadOptions::Defaults();
  read_options.block_size = 8;
  auto parse_options = ParseOptions::Defaults();
  parse_options.pad_short_rows = true;
  auto convert_options = ConvertOptions::Defaults();
  convert_options.default_column_type = utf8();
  convert_options.null_values.clear();
  convert_options.strings_can_be_null = false;

  ASSERT_OK_AND_ASSIGN(auto reader,
                       TableReader::Make(io::default_io_context(), input, read_options,
                                         parse_options, convert_options));
  ASSERT_OK_AND_ASSIGN(auto table, reader->Read());

  auto expected_schema =
      schema({field("a", utf8()), field("b", utf8()), field("c", utf8())});
  auto expected_table = TableFromJSON(expected_schema, {R"([{"a":"1", "b":"2", "c":null},
            {"a":"3", "b":"",  "c":""}])"});
  ASSERT_TRUE(table->Equals(*expected_table));
}

TEST(ReaderTests, IgnoreExtraColumns) {
  auto input =
      std::make_shared<io::BufferReader>(std::make_shared<Buffer>("a,b\n1,2,3\n4,5\n"));
  auto parse_options = ParseOptions::Defaults();
  parse_options.ignore_extra_columns = true;
  auto convert_options = ConvertOptions::Defaults();
  convert_options.default_column_type = int64();

  ASSERT_OK_AND_ASSIGN(auto reader, TableReader::Make(io::default_io_context(), input,
                                                      ReadOptions::Defaults(),
                                                      parse_options, convert_options));
  ASSERT_OK_AND_ASSIGN(auto table, reader->Read());

  auto expected_schema = schema({field("a", int64()), field("b", int64())});
  auto expected_table = TableFromJSON(expected_schema, {R"([
    {"a":1, "b":2},
    {"a":4, "b":5}
  ])"});
  ASSERT_TRUE(table->Equals(*expected_table));
}

TEST(ReaderTests, ShortRowsTypedConverters) {
  auto input = std::make_shared<io::BufferReader>(std::make_shared<Buffer>("1,10\n2\n"));
  auto read_options = ReadOptions::Defaults();
  read_options.autogenerate_column_names = true;
  auto parse_options = ParseOptions::Defaults();
  parse_options.pad_short_rows = true;
  auto convert_options = ConvertOptions::Defaults();
  convert_options.column_types["f0"] = int64();
  convert_options.column_types["f1"] = dictionary(int32(), utf8());
  ASSERT_OK_AND_ASSIGN(auto reader,
                       TableReader::Make(io::default_io_context(), input, read_options,
                                         parse_options, convert_options));
  ASSERT_OK_AND_ASSIGN(auto table, reader->Read());
  ASSERT_TRUE(table->column(0)->chunk(0)->Equals(*ArrayFromJSON(int64(), "[1, 2]")));
  const auto& dict_array =
      internal::checked_cast<const DictionaryArray&>(*table->column(1)->chunk(0));
  ASSERT_TRUE(dict_array.indices()->Equals(*ArrayFromJSON(int32(), "[0, null]")));
  ASSERT_TRUE(dict_array.dictionary()->Equals(*ArrayFromJSON(utf8(), "[\"10\"]")));
}

}  // namespace csv
}  // namespace arrow
