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

#include "arrow/dataset/file_parquet.h"

#include <functional>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

#include "arrow/compute/api_scalar.h"
#include "arrow/dataset/dataset_internal.h"
#include "arrow/dataset/parquet_encryption_config.h"
#include "arrow/dataset/scanner.h"
#include "arrow/dataset/test_util_internal.h"
#include "arrow/io/interfaces.h"
#include "arrow/io/memory.h"
#include "arrow/io/test_common.h"
#include "arrow/io/util_internal.h"
#include "arrow/memory_pool.h"
#include "arrow/record_batch.h"
#include "arrow/table.h"
#include "arrow/testing/executor_util.h"
#include "arrow/testing/gtest_util.h"
#include "arrow/testing/util.h"
#include "arrow/type.h"
#include "arrow/type_fwd.h"
#include "arrow/util/io_util.h"
#include "arrow/util/logging_internal.h"
#include "arrow/util/range.h"

#include "parquet/arrow/writer.h"
#include "parquet/file_reader.h"
#include "parquet/metadata.h"
#include "parquet/statistics.h"
#include "parquet/types.h"

namespace arrow {

using internal::checked_cast;
using internal::checked_pointer_cast;

namespace dataset {

using parquet::ArrowWriterProperties;
using parquet::default_arrow_writer_properties;

using parquet::default_writer_properties;
using parquet::WriterProperties;

using parquet::CreateOutputStream;
using parquet::arrow::WriteTable;

using testing::Pointee;

class ParquetFormatHelper {
 public:
  using FormatType = ParquetFileFormat;

  static Result<std::shared_ptr<Buffer>> Write(
      RecordBatchReader* reader,
      const std::shared_ptr<ArrowWriterProperties>& arrow_properties =
          default_arrow_writer_properties()) {
    auto pool = ::arrow::default_memory_pool();
    std::shared_ptr<Buffer> out;
    auto sink = CreateOutputStream(pool);
    RETURN_NOT_OK(WriteRecordBatchReader(reader, pool, sink, default_writer_properties(),
                                         arrow_properties));
    return sink->Finish();
  }
  static std::shared_ptr<ParquetFileFormat> MakeFormat() {
    return std::make_shared<ParquetFileFormat>();
  }

 private:
  static Status WriteRecordBatch(const RecordBatch& batch,
                                 parquet::arrow::FileWriter* writer) {
    auto schema = batch.schema();

    if (!schema->Equals(*writer->schema(), false)) {
      return Status::Invalid("RecordBatch schema does not match this writer's. batch:'",
                             schema->ToString(), "' this:'", writer->schema()->ToString(),
                             "'");
    }

    RETURN_NOT_OK(writer->NewRowGroup());
    for (int i = 0; i < batch.num_columns(); i++) {
      RETURN_NOT_OK(writer->WriteColumnChunk(*batch.column(i)));
    }

    return Status::OK();
  }

  static Status WriteRecordBatchReader(RecordBatchReader* reader,
                                       parquet::arrow::FileWriter* writer) {
    auto schema = reader->schema();

    if (!schema->Equals(*writer->schema(), false)) {
      return Status::Invalid("RecordBatch schema does not match this writer's. batch:'",
                             schema->ToString(), "' this:'", writer->schema()->ToString(),
                             "'");
    }

    return MakeFunctionIterator([reader] { return reader->Next(); })
        .Visit([&](std::shared_ptr<RecordBatch> batch) {
          return WriteRecordBatch(*batch, writer);
        });
  }

  static Status WriteRecordBatchReader(
      RecordBatchReader* reader, MemoryPool* pool,
      const std::shared_ptr<io::OutputStream>& sink,
      const std::shared_ptr<WriterProperties>& properties = default_writer_properties(),
      const std::shared_ptr<ArrowWriterProperties>& arrow_properties =
          default_arrow_writer_properties()) {
    std::unique_ptr<parquet::arrow::FileWriter> writer;
    ARROW_ASSIGN_OR_RAISE(writer,
                          parquet::arrow::FileWriter::Open(*reader->schema(), pool, sink,
                                                           properties, arrow_properties));
    RETURN_NOT_OK(WriteRecordBatchReader(reader, writer.get()));
    return writer->Close();
  }
};

class DelayedBufferReader : public ::arrow::io::BufferReader {
 public:
  explicit DelayedBufferReader(const std::shared_ptr<::arrow::Buffer>& buffer)
      : ::arrow::io::BufferReader(buffer) {}

  ::arrow::Future<std::shared_ptr<Buffer>> ReadAsync(
      const ::arrow::io::IOContext& io_context, int64_t position,
      int64_t nbytes) override {
    read_async_count.fetch_add(1);
    auto self = std::dynamic_pointer_cast<DelayedBufferReader>(shared_from_this());
    return DeferNotOk(::arrow::io::internal::SubmitIO(
        io_context, [self, position, nbytes]() -> Result<std::shared_ptr<Buffer>> {
          std::this_thread::sleep_for(std::chrono::seconds(1));
          return self->DoReadAt(position, nbytes, /*allow_short_read=*/false);
        }));
  }

  std::atomic<int> read_async_count{0};
};

using CustomizeScanOptionsWithThreadPool =
    std::function<void(ScanOptions&, arrow::internal::ThreadPool*)>;

class TestParquetFileFormat : public FileFormatFixtureMixin<ParquetFormatHelper> {
 public:
  RecordBatchIterator Batches(Fragment* fragment) {
    EXPECT_OK_AND_ASSIGN(auto batch_gen, fragment->ScanBatchesAsync(opts_));
    return MakeGeneratorIterator(batch_gen);
  }

  std::shared_ptr<RecordBatch> SingleBatch(Fragment* fragment) {
    auto batches = IteratorToVector(Batches(fragment));
    EXPECT_EQ(batches.size(), 1);
    return batches.front();
  }

  void CountRowsAndBatchesInScan(Fragment* fragment, int64_t expected_rows,
                                 int64_t expected_batches) {
    int64_t actual_rows = 0;
    int64_t actual_batches = 0;

    for (auto maybe_batch : Batches(fragment)) {
      ASSERT_OK_AND_ASSIGN(auto batch, maybe_batch);
      actual_rows += batch->num_rows();
      ++actual_batches;
    }

    EXPECT_EQ(actual_rows, expected_rows);
    EXPECT_EQ(actual_batches, expected_batches);
  }

  void CountRowsAndBatchesInScan(const std::shared_ptr<Fragment>& fragment,
                                 int64_t expected_rows, int64_t expected_batches) {
    return CountRowsAndBatchesInScan(fragment.get(), expected_rows, expected_batches);
  }

  void CountRowGroupsInFragment(const std::shared_ptr<Fragment>& fragment,
                                std::vector<int> expected_row_groups,
                                compute::Expression filter) {
    SetFilter(filter);

    auto parquet_fragment = checked_pointer_cast<ParquetFileFragment>(fragment);
    ASSERT_OK_AND_ASSIGN(auto fragments, parquet_fragment->SplitByRowGroup(opts_->filter))

    EXPECT_EQ(fragments.size(), expected_row_groups.size());
    for (size_t i = 0; i < fragments.size(); i++) {
      auto expected = expected_row_groups[i];
      auto parquet_fragment = checked_pointer_cast<ParquetFileFragment>(fragments[i]);

      EXPECT_EQ(parquet_fragment->row_groups(), std::vector<int>{expected});
      EXPECT_EQ(SingleBatch(parquet_fragment.get())->num_rows(), expected + 1);
    }
  }

  void TestMultithreadedRegression(CustomizeScanOptionsWithThreadPool customizer) {
    auto reader = MakeGeneratedRecordBatch(schema({field("utf8", utf8())}), 10000, 100);
    ASSERT_OK_AND_ASSIGN(auto buffer, ParquetFormatHelper::Write(reader.get()));

    std::vector<Future<>> completes;
    std::vector<std::shared_ptr<arrow::internal::ThreadPool>> pools;

    for (int idx = 0; idx < 2; ++idx) {
      auto buffer_reader = std::make_shared<DelayedBufferReader>(buffer);
      auto source = std::make_shared<FileSource>(buffer_reader, buffer->size());
      auto fragment = MakeFragment(*source);
      std::shared_ptr<Scanner> scanner;

      {
        auto options = std::make_shared<ScanOptions>();
        ASSERT_OK_AND_ASSIGN(auto thread_pool, arrow::internal::ThreadPool::Make(1));
        pools.emplace_back(thread_pool);
        customizer(*options, pools.back().get());
        auto fragment_scan_options = std::make_shared<ParquetFragmentScanOptions>();
        fragment_scan_options->arrow_reader_properties->set_pre_buffer(true);

        options->fragment_scan_options = fragment_scan_options;
        ScannerBuilder builder(ArithmeticDatasetFixture::schema(), fragment, options);

        ASSERT_OK(builder.UseThreads(true));
        ASSERT_OK(builder.BatchSize(10000));
        ASSERT_OK_AND_ASSIGN(scanner, builder.Finish());
      }

      ASSERT_OK_AND_ASSIGN(auto batch, scanner->Head(10000));
      [[maybe_unused]] auto fut = scanner->ScanBatchesUnorderedAsync();
      // Random ReadAsync calls, generate some futures to make the state machine
      // more complex.
      for (int yy = 0; yy < 16; yy++) {
        completes.emplace_back(
            buffer_reader->ReadAsync(::arrow::io::IOContext(), 0, 1001));
      }
      scanner = nullptr;
    }

    for (auto& f : completes) {
      f.Wait();
    }
  }
};

TEST_F(TestParquetFileFormat, InspectFailureWithRelevantError) {
  TestInspectFailureWithRelevantError(StatusCode::Invalid, "Parquet");
}
TEST_F(TestParquetFileFormat, Inspect) { TestInspect(); }

TEST_F(TestParquetFileFormat, InspectDictEncoded) {
  auto reader = GetRecordBatchReader(schema({field("utf8", utf8())}));
  auto source = GetFileSource(reader.get());

  format_->reader_options.dict_columns = {"utf8"};
  ASSERT_OK_AND_ASSIGN(auto actual, format_->Inspect(*source.get()));

  Schema expected_schema({field("utf8", dictionary(int32(), utf8()))});
  AssertSchemaEqual(*actual, expected_schema, /* check_metadata = */ false);
}

TEST_F(TestParquetFileFormat, IsSupported) { TestIsSupported(); }

TEST_F(TestParquetFileFormat, WriteRecordBatchReader) { TestWrite(); }

TEST_F(TestParquetFileFormat, WriteRecordBatchReaderCustomOptions) {
  TimeUnit::type coerce_timestamps_to = TimeUnit::MICRO,
                 coerce_timestamps_from = TimeUnit::NANO;

  auto reader =
      GetRecordBatchReader(schema({field("ts", timestamp(coerce_timestamps_from))}));
  auto options =
      checked_pointer_cast<ParquetFileWriteOptions>(format_->DefaultWriteOptions());
  options->writer_properties = parquet::WriterProperties::Builder()
                                   .created_by("TestParquetFileFormat")
                                   ->disable_statistics()
                                   ->build();
  options->arrow_writer_properties = parquet::ArrowWriterProperties::Builder()
                                         .coerce_timestamps(coerce_timestamps_to)
                                         ->allow_truncated_timestamps()
                                         ->build();

  auto written = WriteToBuffer(reader->schema(), options);

  EXPECT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(FileSource{written}));
  EXPECT_OK_AND_ASSIGN(auto actual_schema, fragment->ReadPhysicalSchema());
  AssertSchemaEqual(Schema({field("ts", timestamp(coerce_timestamps_to))}),
                    *actual_schema);
}

TEST_F(TestParquetFileFormat, CountRows) { TestCountRows(); }

TEST_F(TestParquetFileFormat, FragmentEquals) { TestFragmentEquals(); }

TEST_F(TestParquetFileFormat, PredicatePushdownWithCast) {
  auto physical_schema = schema({field("x", utf8())});
  auto dataset_schema = schema({field("x", timestamp(TimeUnit::SECOND))});
  auto timestamp_filter =
      less_equal(field_ref("x"), literal(TimestampScalar(1230854400, TimeUnit::SECOND)));
  ASSERT_OK_AND_ASSIGN(
      auto string_filter,
      less(field_ref("x"), literal("2009-01-01")).Bind(*physical_schema));
  auto options = std::make_shared<ScanOptions>();

  struct Case {
    const char* rows;
    const char* expected;
  };
  for (const auto& test :
       {Case{R"([["2009-01-01 12:00:00"], ["2009-01-03 12:00:00"]])",
             R"([["2009-01-01 12:00:00"]])"},
        Case{R"([["2009-01-01 12:00:00"], ["2009-01-01 12:00:00"]])",
             R"([["2009-01-01 12:00:00"], ["2009-01-01 12:00:00"]])"},
        Case{R"([["2009-01-01 12:00:00"], ["2009-01-03 12:00:00"], [null]])",
             R"([["2009-01-01 12:00:00"]])"},
        Case{R"([[null], [null]])", "[]"}}) {
    SCOPED_TRACE(test.rows);
    auto batch = RecordBatchFromJSON(physical_schema, test.rows);
    ASSERT_OK_AND_ASSIGN(auto reader, RecordBatchReader::Make({batch}, physical_schema));
    auto source = GetFileSource(reader.get());
    auto expected = TableFromJSON(dataset_schema, {test.expected});
    ASSERT_OK_AND_ASSIGN(auto control, format_->MakeFragment(*source));
    ASSERT_FINISHES_OK_AND_ASSIGN(auto expected_count,
                                  control->CountRows(string_filter, options));
    if (batch->column(0)->null_count() == 0) {
      ASSERT_EQ(expected_count, std::make_optional<int64_t>(0));
    }

    for (bool scan_strings_first : {true, false}) {
      SCOPED_TRACE(scan_strings_first);
      ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));
      auto check_string_pruning = [&] {
        // Preserve the physical-schema fast count, including its nullable limitation.
        ASSERT_FINISHES_OK_AND_EQ(expected_count,
                                  fragment->CountRows(string_filter, options));
      };
      if (scan_strings_first) check_string_pruning();

      // Filtering must produce the same result when this fragment has cached statistics.
      ScannerBuilder builder(dataset_schema, fragment, std::make_shared<ScanOptions>());
      ASSERT_OK(builder.Filter(timestamp_filter));
      ASSERT_OK_AND_ASSIGN(auto scanner, builder.Finish());
      ASSERT_OK_AND_ASSIGN(auto actual, scanner->ToTable());
      AssertTablesEqual(*expected, *actual, /*same_chunk_layout=*/false);

      if (!scan_strings_first) check_string_pruning();
    }
  }
}

TEST_F(TestParquetFileFormat, PredicatePushdownWithCastKeepsOtherColumnStatistics) {
  auto physical_schema = schema({field("x", utf8()), field("y", int32())});
  auto dataset_schema =
      schema({field("x", timestamp(TimeUnit::SECOND)), field("y", int32())});
  auto table = TableFromJSON(
      physical_schema, {R"([["2009-01-01 12:00:00", 1], ["2009-01-03 12:00:00", 1]])",
                        R"([["2009-01-01 12:00:00", 2], ["2009-01-03 12:00:00", 2]])"});
  TableBatchReader reader(*table);
  auto source = GetFileSource(&reader);
  ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));
  auto parquet_fragment = checked_pointer_cast<ParquetFileFragment>(fragment);
  ASSERT_OK(parquet_fragment->EnsureCompleteMetadata());
  ASSERT_EQ(parquet_fragment->metadata()->num_row_groups(), 2);

  // Cache both physical columns before scanning with a different type for x.
  ASSERT_OK_AND_ASSIGN(auto warmup, and_(greater(field_ref("x"), literal("2009")),
                                         less(field_ref("y"), literal(3)))
                                        .Bind(*physical_schema));
  ASSERT_OK_AND_ASSIGN(auto warmup_groups, parquet_fragment->SplitByRowGroup(warmup));
  ASSERT_EQ(warmup_groups.size(), 2);

  auto filter = and_(
      less_equal(field_ref("x"), literal(TimestampScalar(1230854400, TimeUnit::SECOND))),
      equal(field_ref("y"), literal(1)));
  ASSERT_OK_AND_ASSIGN(auto bound_filter, filter.Bind(*dataset_schema));
  ASSERT_OK_AND_ASSIGN(auto groups, parquet_fragment->SplitByRowGroup(bound_filter));
  ASSERT_EQ(groups.size(), 1);
  EXPECT_EQ(checked_pointer_cast<ParquetFileFragment>(groups[0])->row_groups(),
            (std::vector<int>{0}));

  ScannerBuilder builder(dataset_schema, fragment, std::make_shared<ScanOptions>());
  ASSERT_OK(builder.Filter(filter));
  ASSERT_OK_AND_ASSIGN(auto scanner, builder.Finish());
  ASSERT_OK_AND_ASSIGN(auto actual, scanner->ToTable());
  auto expected = TableFromJSON(dataset_schema, {R"([["2009-01-01 12:00:00", 1]])"});
  AssertTablesEqual(*expected, *actual, /*same_chunk_layout=*/false);
}

TEST_F(TestParquetFileFormat, PredicatePushdownTimestampSchemaChange) {
  struct Case {
    std::shared_ptr<DataType> physical;
    std::shared_ptr<DataType> logical;
    const char* rows;
    int64_t upper_bound;
    const char* expected;
  };
  for (const auto& test :
       {Case{timestamp(TimeUnit::MILLI), timestamp(TimeUnit::MILLI, "UTC"),
             "[[1000], [2000]]", 1000, "[[1000]]"},
        Case{timestamp(TimeUnit::NANO), timestamp(TimeUnit::SECOND),
             "[[1000000000], [2000000000]]", 32503680000LL, "[[1], [2]]"}}) {
    SCOPED_TRACE(test.logical->ToString());
    auto physical_schema = schema({field("x", test.physical)});
    auto logical_schema = schema({field("x", test.logical)});
    auto batch = RecordBatchFromJSON(physical_schema, test.rows);
    ASSERT_OK_AND_ASSIGN(auto reader, RecordBatchReader::Make({batch}, physical_schema));
    auto source = GetFileSource(reader.get());
    ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));
    ScannerBuilder builder(logical_schema, fragment, std::make_shared<ScanOptions>());
    ASSERT_OK(builder.Filter(less_equal(
        field_ref("x"),
        literal(std::make_shared<TimestampScalar>(test.upper_bound, test.logical)))));
    ASSERT_OK_AND_ASSIGN(auto scanner, builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto actual, scanner->ToTable());
    auto expected = TableFromJSON(logical_schema, {test.expected});
    AssertTablesEqual(*expected, *actual, /*same_chunk_layout=*/false);
  }
}

TEST_F(TestParquetFileFormat, PredicatePushdownWithLosslessCasts) {
  struct Case {
    std::shared_ptr<DataType> physical;
    std::shared_ptr<DataType> logical;
    const char* rows;
    const char* cutoff;
    const char* expected = nullptr;
  };
  const char* numbers = "[[1], [2], [20], [21]]";
  const char* strings = R"([["a"], ["b"], ["x"], ["y"]])";
  for (const auto& test :
       {Case{int32(), int64(), numbers, "[10]"},
        Case{uint32(), uint64(), numbers, "[10]"},
        Case{uint32(), int64(), numbers, "[10]"},
        Case{float32(), float64(), numbers, "[10]"},
        Case{int32(), float64(), numbers, "[10]"},
        Case{uint32(), float64(), numbers, "[10]"},
        Case{int16(), float32(), numbers, "[10]"},
        Case{uint16(), float32(), numbers, "[10]"},
        Case{large_utf8(), utf8(), strings, R"(["m"])"},
        Case{utf8(), large_utf8(), strings, R"(["m"])"},
        Case{large_binary(), binary(), strings, R"(["m"])"},
        Case{binary(), large_binary(), strings, R"(["m"])"},
        Case{fixed_size_binary(2), large_binary(), R"([["aa"], ["bb"], ["xx"], ["yy"]])",
             R"(["mm"])"},
        Case{utf8(), binary(), strings, R"(["m"])"},
        Case{large_utf8(), large_binary(), strings, R"(["m"])"},
        Case{time32(TimeUnit::MILLI), time64(TimeUnit::MICRO), numbers, "[10000]",
             "[[1000], [2000]]"},
        Case{time32(TimeUnit::MILLI), time64(TimeUnit::NANO), numbers, "[10000000]",
             "[[1000000], [2000000]]"},
        Case{time64(TimeUnit::MICRO), time64(TimeUnit::NANO), numbers, "[10000]",
             "[[1000], [2000]]"},
        Case{time64(TimeUnit::NANO), time64(TimeUnit::MICRO),
             "[[1000], [2000], [20000], [21000]]", "[10]", "[[1], [2]]"},
        Case{decimal128(10, 2), decimal128(12, 2),
             R"([["1.00"], ["2.00"], ["20.00"], ["21.00"]])", R"(["10.00"])"},
        Case{timestamp(TimeUnit::MICRO), timestamp(TimeUnit::NANO), numbers, "[10000]",
             "[[1000], [2000]]"},
        Case{timestamp(TimeUnit::MILLI), timestamp(TimeUnit::MICRO), numbers, "[10000]",
             "[[1000], [2000]]"},
        Case{timestamp(TimeUnit::MICRO, "UTC"), timestamp(TimeUnit::NANO, "UTC"), numbers,
             "[10000]", "[[1000], [2000]]"},
        Case{date32(), date64(), numbers, "[864000000]", "[[86400000], [172800000]]"},
        Case{date32(), timestamp(TimeUnit::SECOND), numbers, "[864000]",
             "[[86400], [172800]]"},
        Case{date32(), timestamp(TimeUnit::MILLI), numbers, "[864000000]",
             "[[86400000], [172800000]]"}}) {
    SCOPED_TRACE(test.physical->ToString() + " -> " + test.logical->ToString());
    auto physical_schema = schema({field("x", test.physical)});
    auto logical_schema = schema({field("x", test.logical)});
    auto batch = RecordBatchFromJSON(physical_schema, test.rows);
    auto table =
        Table::FromRecordBatches({batch->Slice(0, 2), batch->Slice(2)}).ValueOrDie();
    TableBatchReader reader(*table);
    ASSERT_OK_AND_ASSIGN(
        auto source,
        ParquetFormatHelper::Write(
            &reader, ArrowWriterProperties::Builder().store_schema()->build())
            .As<FileSource>());
    ASSERT_OK_AND_ASSIGN(auto cutoff,
                         ArrayFromJSON(test.logical, test.cutoff)->GetScalar(0));
    auto expected =
        TableFromJSON(logical_schema, {test.expected ? test.expected : test.rows})
            ->Slice(0, 2);
    for (bool by_index : {false, true}) {
      ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(source));
      ASSERT_OK_AND_ASSIGN(auto actual_schema, fragment->ReadPhysicalSchema());
      AssertSchemaEqual(*physical_schema, *actual_schema);
      auto parquet_fragment = checked_pointer_cast<ParquetFileFragment>(fragment);
      for (int reuse = 0; reuse < 2; ++reuse) {
        SCOPED_TRACE(reuse);
        SCOPED_TRACE(by_index);
        auto filter =
            less(field_ref(by_index ? FieldRef(0) : FieldRef("x")), literal(cutoff));
        ASSERT_OK_AND_ASSIGN(auto bound, filter.Bind(*logical_schema));
        ASSERT_OK_AND_ASSIGN(auto groups, parquet_fragment->SplitByRowGroup(bound));
        ASSERT_EQ(groups.size(), 1);
        EXPECT_EQ(checked_pointer_cast<ParquetFileFragment>(groups[0])->row_groups(),
                  (std::vector<int>{0}));
        auto options = std::make_shared<ScanOptions>();
        options->dataset_schema = logical_schema;
        ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(2),
                                  fragment->CountRows(bound, options));
        ScannerBuilder builder(logical_schema, fragment, options);
        ASSERT_OK(builder.Filter(filter));
        ASSERT_OK_AND_ASSIGN(auto scanner, builder.Finish());
        ASSERT_OK_AND_ASSIGN(auto actual, scanner->ToTable());
        AssertTablesEqual(*expected, *actual, /*same_chunk_layout=*/false);
      }
    }
  }
}

TEST_F(TestParquetFileFormat, CastStatisticsPreserveNulls) {
  auto physical = schema({field("x", utf8())});
  auto logical = schema({field("x", timestamp(TimeUnit::SECOND))});
  auto table = TableFromJSON(
      physical,
      {R"([[null], [null]])", R"([["2009-01-01"], ["2009-01-03"], ["2009-01-04"]])"});
  TableBatchReader reader(*table);
  auto source = GetFileSource(&reader);
  auto options = std::make_shared<ScanOptions>();
  options->dataset_schema = logical;
  for (bool physical_first : {false, true}) {
    ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));
    auto parquet = checked_pointer_cast<ParquetFileFragment>(fragment);
    ASSERT_OK_AND_ASSIGN(auto warmup,
                         less(field_ref("x"), literal("2010")).Bind(*physical));
    if (physical_first) {
      ASSERT_OK(parquet->SplitByRowGroup(warmup));
    }
    for (bool nulls : {true, false}) {
      auto filter = nulls ? is_null(field_ref("x")) : is_valid(field_ref("x"));
      ASSERT_OK_AND_ASSIGN(auto bound, filter.Bind(*logical));
      ASSERT_OK_AND_ASSIGN(auto groups, parquet->SplitByRowGroup(bound));
      ASSERT_EQ(groups.size(), 1);
      EXPECT_EQ(checked_pointer_cast<ParquetFileFragment>(groups[0])->row_groups(),
                (std::vector<int>{nulls ? 0 : 1}));
      ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(nulls ? 2 : 3),
                                fragment->CountRows(bound, options));
      ScannerBuilder builder(logical, fragment, options);
      ASSERT_OK(builder.Filter(filter));
      ASSERT_OK_AND_ASSIGN(auto scanner, builder.Finish());
      ASSERT_OK_AND_ASSIGN(auto actual, scanner->ToTable());
      EXPECT_EQ(actual->num_rows(), nulls ? 2 : 3);
    }
    ASSERT_OK_AND_ASSIGN(auto groups, parquet->SplitByRowGroup(warmup));
    ASSERT_EQ(groups.size(), 1);
    EXPECT_EQ(checked_pointer_cast<ParquetFileFragment>(groups[0])->row_groups(),
              (std::vector<int>{1}));
  }
}

TEST_F(TestParquetFileFormat, CastStatisticsPreserveNaNOptions) {
  auto physical = schema({field("x", utf8())});
  auto logical = schema({field("x", float64())});
  auto table = TableFromJSON(physical, {R"([["NaN"], ["NaN"]])", R"([["1"], ["1"]])"});
  TableBatchReader reader(*table);
  auto source = GetFileSource(&reader);
  for (bool nan_is_null : {false, true}) {
    for (bool negate : {false, true}) {
      auto filter = is_null(field_ref("x"), nan_is_null);
      if (negate) filter = compute::not_(filter);
      ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));
      auto parquet = checked_pointer_cast<ParquetFileFragment>(fragment);
      auto options = std::make_shared<ScanOptions>();
      options->dataset_schema = logical;
      ASSERT_OK_AND_ASSIGN(auto bound, filter.Bind(*logical));
      ASSERT_OK_AND_ASSIGN(auto groups, parquet->SplitByRowGroup(bound));
      EXPECT_EQ(groups.size(), nan_is_null || negate ? 2 : 0);
      auto expected_fast = nan_is_null ? std::optional<int64_t>{}
                                       : std::make_optional<int64_t>(negate ? 4 : 0);
      ASSERT_FINISHES_OK_AND_EQ(expected_fast, fragment->CountRows(bound, options));
      ScannerBuilder builder(logical, fragment, options);
      ASSERT_OK(builder.Filter(filter));
      ASSERT_OK_AND_ASSIGN(auto scanner, builder.Finish());
      int64_t expected = nan_is_null ? 2 : (negate ? 4 : 0);
      ASSERT_OK_AND_ASSIGN(auto count, scanner->CountRows());
      EXPECT_EQ(count, expected);
      ASSERT_OK_AND_ASSIGN(auto actual, scanner->ToTable());
      EXPECT_EQ(actual->num_rows(), expected);
    }
  }
}

TEST_F(TestParquetFileFormat, CastStatisticsWithZeroArgumentCall) {
  auto physical = schema({field("x", utf8())});
  auto logical = schema({field("x", float64())});
  auto table = TableFromJSON(physical, {R"([["1"], ["2"]])"});
  TableBatchReader reader(*table);
  auto source = GetFileSource(&reader);
  ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));
  auto filter =
      and_(is_valid(field_ref("x")),
           less(compute::call("random", {}, compute::RandomOptions::FromSeed(7)),
                literal(2.0)));
  auto options = std::make_shared<ScanOptions>();
  options->dataset_schema = logical;
  ASSERT_OK_AND_ASSIGN(auto bound, filter.Bind(*logical));
  ASSERT_FINISHES_OK_AND_EQ(std::optional<int64_t>{},
                            fragment->CountRows(bound, options));
  ScannerBuilder builder(logical, fragment, options);
  ASSERT_OK(builder.Filter(filter));
  ASSERT_OK_AND_ASSIGN(auto scanner, builder.Finish());
  ASSERT_OK_AND_ASSIGN(auto actual, scanner->ToTable());
  EXPECT_EQ(actual->num_rows(), 2);
}

TEST_F(TestParquetFileFormat, PredicatePushdownWithFloatNarrowing) {
  auto physical = schema({field("x", float64())});
  auto logical = schema({field("x", float32())});
  auto table =
      TableFromJSON(physical, {"[[0.5], [0.75]]", "[[1.0000000001], [1.0000000002]]"});
  TableBatchReader reader(*table);
  auto source = GetFileSource(&reader);
  ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));
  ScannerBuilder builder(logical, fragment, std::make_shared<ScanOptions>());
  // Both values in the second row group round to the inclusive filter boundary.
  ASSERT_OK(builder.Filter(less_equal(field_ref("x"), literal(1.0F))));
  ASSERT_OK_AND_ASSIGN(auto scanner, builder.Finish());
  ASSERT_OK_AND_ASSIGN(auto count, scanner->CountRows());
  EXPECT_EQ(count, 4);
  ASSERT_OK_AND_ASSIGN(auto actual, scanner->ToTable());
  auto expected = TableFromJSON(logical, {"[[0.5], [0.75], [1.0], [1.0]]"});
  AssertTablesEqual(*expected, *actual, /*same_chunk_layout=*/false);
}

TEST_F(TestParquetFileFormat, CastStatisticsConservativeFallback) {
  for (const auto& types :
       {std::make_pair(int32(), int16()), std::make_pair(int32(), uint64()),
        std::make_pair(int64(), float64()), std::make_pair(float64(), float32()),
        std::make_pair(date32(), timestamp(TimeUnit::MICRO)),
        std::make_pair(time64(TimeUnit::MICRO), time32(TimeUnit::MILLI))}) {
    SCOPED_TRACE(types.first->ToString() + " -> " + types.second->ToString());
    auto physical = schema({field("x", types.first)});
    auto logical = schema({field("x", types.second)});
    auto table = TableFromJSON(physical, {"[[1], [2]]", "[[20], [21]]"});
    TableBatchReader reader(*table);
    auto source = GetFileSource(&reader);
    ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));
    auto parquet = checked_pointer_cast<ParquetFileFragment>(fragment);
    ASSERT_OK_AND_ASSIGN(auto cutoff, ArrayFromJSON(types.second, "[10]")->GetScalar(0));
    ASSERT_OK_AND_ASSIGN(auto bound,
                         less(field_ref("x"), literal(cutoff)).Bind(*logical));
    ASSERT_OK_AND_ASSIGN(auto groups, parquet->SplitByRowGroup(bound));
    ASSERT_EQ(groups.size(), 2);
    auto options = std::make_shared<ScanOptions>();
    options->dataset_schema = logical;
    ASSERT_FINISHES_OK_AND_EQ(std::optional<int64_t>{},
                              fragment->CountRows(bound, options));
  }
}

TEST_F(TestParquetFileFormat, MissingColumnStatistics) {
  auto physical = schema({field("x", int32()), field("y", int32())});
  auto table = TableFromJSON(physical, {"[[1, 1], [2, 2]]", "[[20, 20], [21, 21]]"});
  auto sink = CreateOutputStream(default_memory_pool());
  auto properties = WriterProperties::Builder().disable_statistics("x")->build();
  ASSERT_OK(WriteTable(*table, default_memory_pool(), sink, 2, properties));
  ASSERT_OK_AND_ASSIGN(auto buffer, sink->Finish());
  ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(FileSource(buffer)));
  auto parquet = checked_pointer_cast<ParquetFileFragment>(fragment);
  auto options = std::make_shared<ScanOptions>();
  options->dataset_schema = physical;
  ASSERT_OK_AND_ASSIGN(auto x, less(field_ref("x"), literal(10)).Bind(*physical));
  ASSERT_OK_AND_ASSIGN(auto y, less(field_ref("y"), literal(10)).Bind(*physical));
  for (int reuse = 0; reuse < 2; ++reuse) {
    ASSERT_OK_AND_ASSIGN(auto groups, parquet->SplitByRowGroup(x));
    EXPECT_EQ(groups.size(), 2);
    ASSERT_FINISHES_OK_AND_EQ(std::optional<int64_t>{}, fragment->CountRows(x, options));
    ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(2),
                              fragment->CountRows(y, options));
  }
}

TEST_F(TestParquetFileFormat, CombinedStatisticsRespectColumnsAndTypes) {
  auto physical = schema({field("x", int32()), field("y", int32()), field("z", int32())});
  auto narrowed = schema({field("x", int16()), field("y", int32()), field("z", int32())});
  auto table =
      TableFromJSON(physical, {"[[1, 1, 1], [1, 2, 2]]", "[[20, 1, 1], [20, 2, 2]]"});
  ASSERT_OK(table->ValidateFull());
  TableBatchReader reader(*table);
  auto source = GetFileSource(&reader);
  ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));
  auto options = std::make_shared<ScanOptions>();
  auto filter =
      and_(less(field_ref("x"), literal(10)), less(field_ref("y"), literal(10)));
  ASSERT_OK_AND_ASSIGN(auto bound, filter.Bind(*physical));
  ASSERT_OK_AND_ASSIGN(auto cast_bound, filter.Bind(*narrowed));
  for (int reuse = 0; reuse < 2; ++reuse) {
    options->dataset_schema = physical;
    ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(2),
                              fragment->CountRows(bound, options));
    options->dataset_schema = narrowed;
    ASSERT_FINISHES_OK_AND_EQ(std::optional<int64_t>{},
                              fragment->CountRows(cast_bound, options));
  }
  options->dataset_schema = physical;
  auto other = and_(less(field_ref("y"), literal(10)), less(field_ref("z"), literal(10)));
  ASSERT_OK_AND_ASSIGN(auto other_bound, other.Bind(*physical));
  ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(4),
                            fragment->CountRows(other_bound, options));
}

TEST_F(TestParquetFileFormat, ClearCachedMetadataClearsStatistics) {
  auto mock_fs = std::make_shared<fs::internal::MockFileSystem>(fs::kNoTime);
  auto physical_schema = schema({field("x", int32()), field("y", int32())});
  auto write_file = [&](const char* rows) -> Status {
    auto batch = RecordBatchFromJSON(physical_schema, rows);
    RETURN_NOT_OK(batch->ValidateFull());
    ARROW_ASSIGN_OR_RAISE(auto reader, RecordBatchReader::Make({batch}, physical_schema));
    ARROW_ASSIGN_OR_RAISE(auto buffer, ParquetFormatHelper::Write(reader.get()));
    ARROW_ASSIGN_OR_RAISE(auto output, mock_fs->OpenOutputStream("/cached.parquet"));
    RETURN_NOT_OK(output->Write(buffer));
    return output->Close();
  };
  ASSERT_OK(write_file("[[1, 1], [2, 2]]"));
  ASSERT_OK_AND_ASSIGN(auto fragment,
                       format_->MakeFragment(FileSource("/cached.parquet", mock_fs)));
  auto filter =
      and_(greater(field_ref("x"), literal(8)), greater(field_ref("y"), literal(8)));
  ASSERT_OK_AND_ASSIGN(auto predicate, filter.Bind(*physical_schema));
  auto options = std::make_shared<ScanOptions>();
  ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(0),
                            fragment->CountRows(predicate, options));
  ASSERT_OK(fragment->ClearCachedMetadata());
  ASSERT_OK(write_file("[[10, 10], [20, 20]]"));
  ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(2),
                            fragment->CountRows(predicate, options));
  ASSERT_OK_AND_ASSIGN(auto fresh,
                       format_->MakeFragment(FileSource("/cached.parquet", mock_fs)));
  ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(2),
                            fresh->CountRows(predicate, options));
}

TEST_F(TestParquetFileFormat, CountRowsPredicatePushdown) {
  constexpr int64_t kNumRowGroups = 16;
  constexpr int64_t kTotalNumRows = kNumRowGroups * (kNumRowGroups + 1) / 2;

  // See PredicatePushdown test below for a description of the generated data
  auto reader = ArithmeticDatasetFixture::GetRecordBatchReader(kNumRowGroups);
  auto source = GetFileSource(reader.get());
  auto options = std::make_shared<ScanOptions>();

  auto fragment = MakeFragment(*source);

  ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(kTotalNumRows),
                            fragment->CountRows(literal(true), options));

  for (int i = 1; i <= kNumRowGroups; i++) {
    SCOPED_TRACE(i);
    // The row group for which all values in column i64 == i has i rows
    auto predicate = less_equal(field_ref("i64"), literal(i));
    ASSERT_OK_AND_ASSIGN(predicate, predicate.Bind(*reader->schema()));
    auto expected = i * (i + 1) / 2;
    ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(expected),
                              fragment->CountRows(predicate, options));

    predicate = and_(less_equal(field_ref("i64"), literal(i)),
                     greater_equal(field_ref("i64"), literal(i)));
    ASSERT_OK_AND_ASSIGN(predicate, predicate.Bind(*reader->schema()));
    ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(i),
                              fragment->CountRows(predicate, options));

    predicate = equal(field_ref("i64"), literal(i));
    ASSERT_OK_AND_ASSIGN(predicate, predicate.Bind(*reader->schema()));
    ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(i),
                              fragment->CountRows(predicate, options));
  }

  // Ensure nulls are properly handled
  {
    auto dataset_schema = schema({field("i64", int64())});
    auto null_batch = RecordBatchFromJSON(dataset_schema, R"([
[null],
[null],
[null]
])");
    auto batch = RecordBatchFromJSON(dataset_schema, R"([
[1],
[2]
])");
    auto batch2 = RecordBatchFromJSON(dataset_schema, R"([
[4],
[4]
])");
    ASSERT_OK_AND_ASSIGN(auto reader, RecordBatchReader::Make({null_batch, batch, batch2},
                                                              dataset_schema));
    auto source = GetFileSource(reader.get());
    auto fragment = MakeFragment(*source);
    ASSERT_OK_AND_ASSIGN(
        auto predicate,
        greater_equal(field_ref("i64"), literal(1)).Bind(*dataset_schema));
    ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(4),
                              fragment->CountRows(predicate, options));

    ASSERT_OK_AND_ASSIGN(predicate, is_null(field_ref("i64")).Bind(*dataset_schema));
    ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(3),
                              fragment->CountRows(predicate, options));

    ASSERT_OK_AND_ASSIGN(predicate, is_valid(field_ref("i64")).Bind(*dataset_schema));
    ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(4),
                              fragment->CountRows(predicate, options));
  }
}

TEST_F(TestParquetFileFormat, ScanBatchesAsyncReleasesPreBufferedRowGroups) {
  class CopyingBufferReader : public io::BufferReader {
   public:
    using io::BufferReader::BufferReader;

    Future<std::shared_ptr<Buffer>> ReadAsync(const io::IOContext& ctx, int64_t position,
                                              int64_t nbytes,
                                              bool allow_short_read) override {
      return io::BufferReader::ReadAsync(ctx, position, nbytes, allow_short_read)
          .Then([pool = ctx.pool()](const std::shared_ptr<Buffer>& buffer) {
            return buffer->CopySlice(0, buffer->size(), pool);
          });
    }
  };

  SetSchema({field("i32", int32())});
  SetFilter(literal(true));
  auto expected = RecordBatchFromJSON(opts_->dataset_schema,
                                      "[[0], [1], [2], [3], [4], [5], [6], [7], "
                                      "[8], [9], [10], [11], [12], [13], [14], [15]]");
  constexpr int kNumRowGroups = 4;
  constexpr int kRowGroupSize = 4;
  RecordBatchVector row_groups;
  for (int i = 0; i < kNumRowGroups; ++i) {
    row_groups.push_back(expected->Slice(i * kRowGroupSize, kRowGroupSize));
  }
  ASSERT_OK_AND_ASSIGN(auto reader, RecordBatchReader::Make(std::move(row_groups)));
  ASSERT_OK_AND_ASSIGN(auto buffer, ParquetFormatHelper::Write(reader.get()));

  // Copy source reads into a separate pool to track only cached compressed bytes.
  ProxyMemoryPool read_pool(default_memory_pool());
  MockExecutor executor;
  auto input = std::make_shared<CopyingBufferReader>(buffer);
  auto fragment = MakeFragment(FileSource(input, buffer->size()));
  ASSERT_OK(
      checked_pointer_cast<ParquetFileFragment>(fragment)->EnsureCompleteMetadata());

  auto scan_options = std::make_shared<ParquetFragmentScanOptions>();
  scan_options->arrow_reader_properties->set_pre_buffer(true);
  scan_options->arrow_reader_properties->set_io_context(io::IOContext(&read_pool));
  auto cache_options = io::CacheOptions::Defaults();
  cache_options.hole_size_limit = 0;
  cache_options.range_size_limit = 1;
  scan_options->arrow_reader_properties->set_cache_options(cache_options);
  opts_->fragment_scan_options = scan_options;
  opts_->batch_size = kRowGroupSize / 2;
  opts_->batch_readahead = 0;
  opts_->use_threads = false;
  opts_->cpu_executor = &executor;

  ASSERT_OK_AND_ASSIGN(auto generator, fragment->ScanBatchesAsync(opts_));
  int64_t cached_bytes = read_pool.bytes_allocated();
  ASSERT_GT(cached_bytes, 0);
  for (int i = 0; i < kNumRowGroups * 2; ++i) {
    auto next = generator();
    ASSERT_OK_AND_ASSIGN(auto batch, next.result());
    ASSERT_NE(batch, nullptr);
    AssertBatchesEqual(*expected->Slice(i * opts_->batch_size, opts_->batch_size),
                       *batch);
    // The concatenating generator's queued batch stays within this row group.
    if (i % 2 == 0) {
      const int64_t remaining_bytes = read_pool.bytes_allocated();
      ASSERT_LT(remaining_bytes, cached_bytes);
      if (i / 2 + 1 < kNumRowGroups) {
        ASSERT_GT(remaining_bytes, 0);
      } else {
        ASSERT_EQ(remaining_bytes, 0);
      }
      cached_bytes = remaining_bytes;
    }
  }
  auto end = generator();
  ASSERT_OK_AND_ASSIGN(auto batch, end.result());
  ASSERT_EQ(batch, nullptr);
}

TEST_F(TestParquetFileFormat, PredicatePushdownWithReorderedSchemaAndFieldIndex) {
  auto time_type = timestamp(TimeUnit::MILLI);
  auto physical_schema = schema({field("other", int32()), field("x", time_type)});
  auto logical_schema = schema({field("x", time_type), field("other", int32())});
  auto batch = RecordBatchFromJSON(physical_schema, "[[3000, 1000], [4000, 2000]]");
  ASSERT_OK_AND_ASSIGN(auto reader, RecordBatchReader::Make({batch}, physical_schema));
  auto source = GetFileSource(reader.get());
  auto expected = TableFromJSON(logical_schema, {"[[1000, 3000]]"});
  for (bool index_first : {false, true}) {
    SCOPED_TRACE(index_first);
    ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));
    for (bool by_index : {index_first, !index_first}) {
      SCOPED_TRACE(by_index);
      auto ref = by_index ? FieldRef(0) : FieldRef("x");
      ScannerBuilder builder(logical_schema, fragment, std::make_shared<ScanOptions>());
      ASSERT_OK(builder.Filter(less_equal(
          field_ref(ref), literal(std::make_shared<TimestampScalar>(1000, time_type)))));
      ASSERT_OK_AND_ASSIGN(auto scanner, builder.Finish());
      ASSERT_OK_AND_ASSIGN(auto actual, scanner->ToTable());
      AssertTablesEqual(*expected, *actual, /*same_chunk_layout=*/false);
    }
  }
}

TEST_F(TestParquetFileFormat, PredicatePushdownWithReorderedIntegerFields) {
  auto physical_schema = schema({field("other", int32()), field("x", int32())});
  auto logical_schema = schema({field("x", int32()), field("other", int32())});
  auto table = TableFromJSON(physical_schema,
                             {"[[100, 1], [100, 2], [100, 3]]", "[[0, 20], [0, 21]]"});
  TableBatchReader reader(*table);
  auto source = GetFileSource(&reader);
  auto expected = TableFromJSON(logical_schema, {"[[1, 100], [2, 100], [3, 100]]"});
  for (bool index_first : {false, true}) {
    ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));
    for (bool by_index : {index_first, !index_first}) {
      auto options = std::make_shared<ScanOptions>();
      options->dataset_schema = logical_schema;
      auto filter = less(field_ref(by_index ? FieldRef(0) : FieldRef("x")), literal(10));
      ASSERT_OK_AND_ASSIGN(auto bound, filter.Bind(*logical_schema));
      ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(3),
                                fragment->CountRows(bound, options));
      ScannerBuilder builder(logical_schema, fragment, options);
      ASSERT_OK(builder.Filter(filter));
      ASSERT_OK_AND_ASSIGN(auto scanner, builder.Finish());
      ASSERT_OK_AND_ASSIGN(auto actual, scanner->ToTable());
      AssertTablesEqual(*expected, *actual, /*same_chunk_layout=*/false);
    }
  }
}

TEST_F(TestParquetFileFormat, AmbiguousFieldReferenceDoesNotCacheStatistics) {
  auto physical_schema = schema({field("x", int32()), field("other", int32())});
  auto ambiguous_schema = schema({field("x", int32()), field("x", int32())});
  auto table =
      TableFromJSON(physical_schema, {"[[1, 100], [2, 100]]", "[[20, 0], [21, 0]]"});
  TableBatchReader reader(*table);
  auto source = GetFileSource(&reader);
  ASSERT_OK_AND_ASSIGN(auto named,
                       less(field_ref("x"), literal(10)).Bind(*physical_schema));
  ASSERT_OK_AND_ASSIGN(auto positional,
                       less(field_ref(0), literal(10)).Bind(*ambiguous_schema));
  auto named_options = std::make_shared<ScanOptions>();
  named_options->dataset_schema = physical_schema;
  auto ambiguous_options = std::make_shared<ScanOptions>();
  ambiguous_options->dataset_schema = ambiguous_schema;
  for (bool ambiguous_first : {false, true}) {
    SCOPED_TRACE(ambiguous_first);
    ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));
    if (!ambiguous_first) {
      ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(2),
                                fragment->CountRows(named, named_options));
    }
    ASSERT_FINISHES_OK_AND_EQ(std::optional<int64_t>{},
                              fragment->CountRows(positional, ambiguous_options));
    ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(2),
                              fragment->CountRows(named, named_options));
  }
}

TEST_F(TestParquetFileFormat, AmbiguousStructChildSkipsStatistics) {
  auto physical =
      schema({field("s", struct_({field("other", int32()), field("x", int32())}))});
  auto ambiguous =
      schema({field("s", struct_({field("x", int32()), field("x", int32())}))});
  auto table =
      TableFromJSON(physical, {R"([[{"other":0,"x":1}]])", R"([[{"other":0,"x":20}]])"});
  ASSERT_OK(table->ValidateFull());
  TableBatchReader reader(*table);
  auto source = GetFileSource(&reader);
  ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));
  auto filter = less(field_ref(FieldRef(0, 1)), literal(10));
  auto options = std::make_shared<ScanOptions>();
  options->dataset_schema = physical;
  ASSERT_OK_AND_ASSIGN(auto bound, filter.Bind(*physical));
  ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(1),
                            fragment->CountRows(bound, options));
  options->dataset_schema = ambiguous;
  ASSERT_OK_AND_ASSIGN(auto duplicate, filter.Bind(*ambiguous));
  ASSERT_FINISHES_OK_AND_EQ(std::optional<int64_t>{},
                            fragment->CountRows(duplicate, options));
}

TEST_F(TestParquetFileFormat, MissingStatisticsFieldReference) {
  auto physical_schema = schema({field("x", int32())});
  auto table = TableFromJSON(physical_schema, {"[[1], [2]]", "[[20], [21]]"});
  TableBatchReader reader(*table);
  auto source = GetFileSource(&reader);
  for (bool nested : {false, true}) {
    auto extra_type = nested ? struct_({field("value", int32())}) : int32();
    auto bound_schema = schema({field("x", int32()), field("extra", extra_type)});
    auto ref = nested ? FieldRef(1, 0) : FieldRef(1);
    ASSERT_OK_AND_ASSIGN(auto predicate,
                         less(field_ref(ref), literal(10)).Bind(*bound_schema));
    auto options = std::make_shared<ScanOptions>();
    options->dataset_schema = physical_schema;
    ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));
    ASSERT_FINISHES_OK_AND_EQ(std::optional<int64_t>{},
                              fragment->CountRows(predicate, options));
    ASSERT_OK_AND_ASSIGN(auto named,
                         less(field_ref("x"), literal(10)).Bind(*physical_schema));
    ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(2),
                              fragment->CountRows(named, options));
  }
}

TEST_F(TestParquetFileFormat, PartitionPruningWithFieldIndices) {
  auto physical = schema({field("y", int32())});
  auto logical = schema({field("y", int32()), field("part", int32())});
  auto table = TableFromJSON(physical, {"[[1], [2]]", "[[3], [4], [5]]"});
  TableBatchReader reader(*table);
  auto source = GetFileSource(&reader);
  for (bool partition_by_index : {false, true}) {
    auto partition =
        equal(field_ref(partition_by_index ? FieldRef(1) : FieldRef("part")), literal(1));
    for (bool filter_by_index : {false, true}) {
      // The partition expression is applied as written, like the scanner does, so
      // only references spelled the same way are simplified.
      const bool same_ref = partition_by_index == filter_by_index;
      for (int value : {1, 2}) {
        SCOPED_TRACE(std::to_string(partition_by_index) +
                     std::to_string(filter_by_index) + std::to_string(value));
        ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source, partition));
        auto parquet = checked_pointer_cast<ParquetFileFragment>(fragment);
        auto filter = equal(field_ref(filter_by_index ? FieldRef(1) : FieldRef("part")),
                            literal(value));
        ASSERT_OK_AND_ASSIGN(auto bound, filter.Bind(*logical));
        auto options = std::make_shared<ScanOptions>();
        options->dataset_schema = logical;
        // Count first: an excluded fragment yields no per-row-group expressions.
        std::optional<int64_t> expected_count;
        if (same_ref) expected_count = value == 1 ? 5 : 0;
        ASSERT_FINISHES_OK_AND_EQ(expected_count, fragment->CountRows(bound, options));
        const size_t expected_groups = same_ref && value == 2 ? 0 : 2;
        ASSERT_OK_AND_ASSIGN(auto groups, parquet->SplitByRowGroup(bound, logical.get()));
        EXPECT_EQ(groups.size(), expected_groups);
        ASSERT_OK_AND_ASSIGN(auto subset, parquet->Subset(bound, logical.get()));
        EXPECT_EQ(checked_pointer_cast<ParquetFileFragment>(subset)->row_groups().size(),
                  expected_groups);
        ScannerBuilder builder(logical, fragment, options);
        ASSERT_OK(builder.Filter(filter));
        ASSERT_OK_AND_ASSIGN(auto scanner, builder.Finish());
        ASSERT_OK_AND_ASSIGN(auto count, scanner->CountRows());
        ASSERT_OK_AND_ASSIGN(auto actual, scanner->ToTable());
        EXPECT_EQ(count, actual->num_rows());
      }
    }
  }
}

TEST_F(TestParquetFileFormat, DuplicatePhysicalParentNamesSkipStatistics) {
  auto physical =
      schema({field("s", struct_({field("u", int32())})),
              field("s", struct_({field("x", int32())})), field("y", int32())});
  auto logical =
      schema({field("s", struct_({field("x", int32())})), field("y", int32())});
  auto table =
      TableFromJSON(physical, {R"([[{"u":null},{"x":1},1],[{"u":null},{"x":2},1]])",
                               R"([[{"u":null},{"x":3},2]])"});
  TableBatchReader reader(*table);
  auto source = GetFileSource(&reader);
  ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));
  auto parquet = checked_pointer_cast<ParquetFileFragment>(fragment);
  auto options = std::make_shared<ScanOptions>();
  options->dataset_schema = logical;
  for (bool nulls : {true, false}) {
    auto x = field_ref(FieldRef(0, 0));
    auto filter = nulls ? is_null(x) : is_valid(x);
    ASSERT_OK_AND_ASSIGN(auto bound, filter.Bind(*logical));
    ASSERT_OK_AND_ASSIGN(auto groups, parquet->SplitByRowGroup(bound, logical.get()));
    EXPECT_EQ(groups.size(), 2);
    ASSERT_OK_AND_ASSIGN(auto subset, parquet->Subset(bound, logical.get()));
    EXPECT_EQ(checked_pointer_cast<ParquetFileFragment>(subset)->row_groups(),
              (std::vector<int>{0, 1}));
    ASSERT_FINISHES_OK_AND_EQ(std::optional<int64_t>{},
                              fragment->CountRows(bound, options));
    ScannerBuilder builder(logical, fragment, options);
    ASSERT_OK(builder.Filter(filter));
    ASSERT_OK_AND_ASSIGN(auto scanner, builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto count, scanner->CountRows());
    EXPECT_EQ(count, nulls ? 3 : 0);
    ASSERT_OK_AND_ASSIGN(auto actual, scanner->ToTable());
    EXPECT_EQ(actual->num_rows(), nulls ? 3 : 0);
  }
  ASSERT_OK_AND_ASSIGN(auto y, less(field_ref("y"), literal(2)).Bind(*logical));
  ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(2),
                            fragment->CountRows(y, options));
}

TEST_F(TestParquetFileFormat, DuplicatePhysicalNamesSkipStatistics) {
  auto physical = schema({field("x", int32()), field("x", int32()), field("y", int32())});
  auto logical = schema({field("x", int32()), field("y", int32())});
  auto table = TableFromJSON(
      physical, {"[[1, 1, 1], [2, 2, 2]]", "[[20, 20, 20], [21, 21, 21], [22, 22, 22]]"});
  TableBatchReader reader(*table);
  auto source = GetFileSource(&reader);
  auto options = std::make_shared<ScanOptions>();
  options->dataset_schema = logical;
  ASSERT_OK_AND_ASSIGN(auto x, less(field_ref(0), literal(10)).Bind(*logical));
  ASSERT_OK_AND_ASSIGN(auto y, less(field_ref("y"), literal(10)).Bind(*logical));
  for (bool unique_first : {false, true}) {
    ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));
    auto parquet = checked_pointer_cast<ParquetFileFragment>(fragment);
    if (unique_first) {
      ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(2),
                                fragment->CountRows(y, options));
    }
    ASSERT_FINISHES_OK_AND_EQ(std::optional<int64_t>{}, fragment->CountRows(x, options));
    ASSERT_OK_AND_ASSIGN(auto groups, parquet->SplitByRowGroup(x, logical.get()));
    EXPECT_EQ(groups.size(), 2);
    ASSERT_OK_AND_ASSIGN(auto subset, parquet->Subset(x, logical.get()));
    EXPECT_EQ(checked_pointer_cast<ParquetFileFragment>(subset)->row_groups(),
              (std::vector<int>{0, 1}));
    ASSERT_FINISHES_OK_AND_EQ(std::make_optional<int64_t>(2),
                              fragment->CountRows(y, options));
    ScannerBuilder builder(logical, fragment, options);
    ASSERT_OK(builder.Filter(less(field_ref(0), literal(10))));
    ASSERT_OK_AND_ASSIGN(auto scanner, builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto actual, scanner->ToTable());
    auto expected = TableFromJSON(logical, {"[[1, 1], [2, 2]]"});
    AssertTablesEqual(*expected, *actual, false);
  }
}

TEST_F(TestParquetFileFormat, UnboundPredicateWithSchema) {
  auto physical = schema({field("x", int32())});
  auto table = TableFromJSON(physical, {"[[1], [2]]"});
  TableBatchReader reader(*table);
  auto source = GetFileSource(&reader);
  ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));
  auto parquet = checked_pointer_cast<ParquetFileFragment>(fragment);
  ASSERT_RAISES(
      Invalid, parquet->SplitByRowGroup(less(field_ref(0), literal(10)), physical.get()));
  ASSERT_RAISES(Invalid,
                parquet->Subset(less(field_ref("x"), literal(10)), physical.get()));
}

TEST_F(TestParquetFileFormat, CachedMetadata) {
  // Create a test file
  auto mock_fs = std::make_shared<fs::internal::MockFileSystem>(fs::kNoTime);
  std::shared_ptr<Schema> test_schema = schema({field("x", int32())});
  std::shared_ptr<RecordBatch> batch = RecordBatchFromJSON(test_schema, "[[0]]");
  ASSERT_OK_AND_ASSIGN(std::shared_ptr<io::OutputStream> out_stream,
                       mock_fs->OpenOutputStream("/foo.parquet"));
  ASSERT_OK_AND_ASSIGN(
      std::shared_ptr<FileWriter> writer,
      format_->MakeWriter(out_stream, test_schema, format_->DefaultWriteOptions(),
                          {mock_fs, "/foo.parquet"}));
  ASSERT_OK(writer->Write(batch));
  ASSERT_FINISHES_OK(writer->Finish());

  ASSERT_OK_AND_ASSIGN(std::shared_ptr<io::RandomAccessFile> test_file,
                       mock_fs->OpenInputFile("/foo.parquet"));
  std::shared_ptr<io::TrackedRandomAccessFile> tracked_input =
      io::TrackedRandomAccessFile::Make(test_file.get());

  FileSource source(tracked_input);
  ASSERT_OK_AND_ASSIGN(auto fragment,
                       format_->MakeFragment(std::move(source), literal(true)));
  auto pq_fragment = checked_cast<ParquetFileFragment*>(fragment.get());

  // Read the file the first time, will read metadata
  auto options = std::make_shared<ScanOptions>();
  options->filter = literal(true);
  ASSERT_OK_AND_ASSIGN(
      auto projection_descr,
      ProjectionDescr::FromNames({"x"}, *test_schema, options->add_augmented_fields));
  options->projected_schema = projection_descr.schema;
  options->projection = projection_descr.expression;
  ASSERT_OK_AND_ASSIGN(auto generator, fragment->ScanBatchesAsync(options));
  ASSERT_FINISHES_OK(CollectAsyncGenerator(std::move(generator)));
  ASSERT_NE(nullptr, pq_fragment->metadata());

  ASSERT_GT(tracked_input->bytes_read(), 0);
  int64_t bytes_read_first_time = tracked_input->bytes_read();
  ASSERT_OK(tracked_input->Seek(0));

  // Read the file the second time, should not read metadata
  tracked_input->ResetStats();
  ASSERT_OK_AND_ASSIGN(generator, fragment->ScanBatchesAsync(options));
  ASSERT_FINISHES_OK(CollectAsyncGenerator(std::move(generator)));
  ASSERT_LT(tracked_input->bytes_read(), bytes_read_first_time);

  // Clear cached metadata
  ASSERT_OK(fragment->ClearCachedMetadata());
  ASSERT_EQ(nullptr, pq_fragment->metadata());

  // Read the file a third time, should read metadata
  tracked_input->ResetStats();
  ASSERT_OK_AND_ASSIGN(generator, fragment->ScanBatchesAsync(options));
  ASSERT_FINISHES_OK(CollectAsyncGenerator(std::move(generator)));
  ASSERT_EQ(tracked_input->bytes_read(), bytes_read_first_time);
  ASSERT_NE(nullptr, pq_fragment->metadata());
}

TEST_F(TestParquetFileFormat, MultithreadedScan) {
  constexpr int64_t kNumRowGroups = 16;

  // See PredicatePushdown test below for a description of the generated data
  auto reader = ArithmeticDatasetFixture::GetRecordBatchReader(kNumRowGroups);
  auto source = GetFileSource(reader.get());
  auto options = std::make_shared<ScanOptions>();

  auto fragment = MakeFragment(*source);

  FragmentDataset dataset(ArithmeticDatasetFixture::schema(), {fragment});
  ScannerBuilder builder({&dataset, [](...) {}});

  ASSERT_OK(builder.UseThreads(true));
  ASSERT_OK(builder.Project({call("add", {field_ref("i64"), literal(3)})}, {""}));
  ASSERT_OK_AND_ASSIGN(auto scanner, builder.Finish());

  ASSERT_OK_AND_ASSIGN(auto gen, scanner->ScanBatchesUnorderedAsync());

  auto collect_fut = CollectAsyncGenerator(gen);
  ASSERT_OK_AND_ASSIGN(auto batches, collect_fut.result());

  ASSERT_EQ(batches.size(), kNumRowGroups);
}

TEST_F(TestParquetFileFormat, SingleThreadExecutor) {
  // Reset capacity for io executor
  struct PoolResetGuard {
    int original_capacity = io::GetIOThreadPoolCapacity();
    ~PoolResetGuard() { DCHECK_OK(io::SetIOThreadPoolCapacity(original_capacity)); }
  } guard;
  ASSERT_OK(io::SetIOThreadPoolCapacity(1));

  auto reader = GetRecordBatchReader(schema({field("utf8", utf8())}));

  ASSERT_OK_AND_ASSIGN(auto buffer, ParquetFormatHelper::Write(reader.get()));
  auto buffer_reader = std::make_shared<::arrow::io::BufferReader>(buffer);
  auto source = std::make_shared<FileSource>(std::move(buffer_reader), buffer->size());
  auto options = std::make_shared<ScanOptions>();

  {
    auto fragment = MakeFragment(*source);
    auto count_rows = fragment->CountRows(literal(true), options);
    ASSERT_OK_AND_ASSIGN(auto result, count_rows.MoveResult());
    ASSERT_EQ(expected_rows(), result);
  }
}

class TestParquetFileSystemDataset : public WriteFileSystemDatasetMixin,
                                     public testing::Test {
 public:
  void SetUp() override {
    MakeSourceDataset();
    check_metadata_ = false;
    auto parquet_format = std::make_shared<ParquetFileFormat>();
    format_ = parquet_format;
    SetWriteOptions(parquet_format->DefaultWriteOptions());
  }
};

TEST_F(TestParquetFileSystemDataset, WriteWithIdenticalPartitioningSchema) {
  TestWriteWithIdenticalPartitioningSchema();
}

TEST_F(TestParquetFileSystemDataset, WriteWithUnrelatedPartitioningSchema) {
  TestWriteWithUnrelatedPartitioningSchema();
}

TEST_F(TestParquetFileSystemDataset, WriteWithSupersetPartitioningSchema) {
  TestWriteWithSupersetPartitioningSchema();
}

TEST_F(TestParquetFileSystemDataset, WriteWithEmptyPartitioningSchema) {
  TestWriteWithEmptyPartitioningSchema();
}

TEST_F(TestParquetFileSystemDataset, WriteWithEncryptionConfigNotSupported) {
#ifndef PARQUET_REQUIRE_ENCRYPTION
  // Create a dummy ParquetEncryptionConfig
  std::shared_ptr<ParquetEncryptionConfig> encryption_config =
      std::make_shared<ParquetEncryptionConfig>();

  auto options =
      checked_pointer_cast<ParquetFileWriteOptions>(format_->DefaultWriteOptions());

  // Set the encryption config in the options
  options->parquet_encryption_config = encryption_config;

  // Setup mock filesystem and test data
  auto mock_fs = std::make_shared<fs::internal::MockFileSystem>(fs::kNoTime);
  std::shared_ptr<Schema> test_schema = schema({field("x", int32())});
  std::shared_ptr<RecordBatch> batch = RecordBatchFromJSON(test_schema, "[[0]]");
  ASSERT_OK_AND_ASSIGN(std::shared_ptr<io::OutputStream> out_stream,
                       mock_fs->OpenOutputStream("/foo.parquet"));
  // Try to create a writer with the encryption config
  auto result =
      format_->MakeWriter(out_stream, test_schema, options, {mock_fs, "/foo.parquet"});
  // Expect an error if encryption is not supported in the build
  EXPECT_TRUE(result.status().IsNotImplemented());
#endif
}

class TestParquetFileFormatScan : public FileFormatScanMixin<ParquetFormatHelper> {
 public:
  std::shared_ptr<RecordBatch> SingleBatch(std::shared_ptr<Fragment> fragment) {
    auto batches = IteratorToVector(PhysicalBatches(fragment));
    EXPECT_EQ(batches.size(), 1);
    return batches.front();
  }

  void CountRowsAndBatchesInScan(std::shared_ptr<Fragment> fragment,
                                 int64_t expected_rows, int64_t expected_batches) {
    int64_t actual_rows = 0;
    int64_t actual_batches = 0;

    for (auto maybe_batch : PhysicalBatches(fragment)) {
      ASSERT_OK_AND_ASSIGN(auto batch, maybe_batch);
      actual_rows += batch->num_rows();
      ++actual_batches;
    }

    EXPECT_EQ(actual_rows, expected_rows);
    EXPECT_EQ(actual_batches, expected_batches);
  }

  void CountRowGroupsInFragment(const std::shared_ptr<Fragment>& fragment,
                                std::vector<int> expected_row_groups,
                                compute::Expression filter) {
    SetFilter(filter);

    auto parquet_fragment = checked_pointer_cast<ParquetFileFragment>(fragment);
    ASSERT_OK_AND_ASSIGN(auto fragments, parquet_fragment->SplitByRowGroup(opts_->filter))

    EXPECT_EQ(fragments.size(), expected_row_groups.size());
    for (size_t i = 0; i < fragments.size(); i++) {
      auto expected = expected_row_groups[i];
      auto parquet_fragment = checked_pointer_cast<ParquetFileFragment>(fragments[i]);

      EXPECT_EQ(parquet_fragment->row_groups(), std::vector<int>{expected});
      EXPECT_EQ(SingleBatch(parquet_fragment)->num_rows(), expected + 1);
    }
  }
};

TEST_P(TestParquetFileFormatScan, ScanRecordBatchReader) { TestScan(); }
TEST_P(TestParquetFileFormatScan, ScanBatchSize) { TestScanBatchSize(); }
TEST_P(TestParquetFileFormatScan, ScanNoReadahead) { TestScanNoReadahead(); }
TEST_P(TestParquetFileFormatScan, ScanRecordBatchReaderProjected) { TestScanProjected(); }
TEST_P(TestParquetFileFormatScan, ScanRecordBatchReaderProjectedNested) {
  // TODO(ARROW-1888): enable fine-grained column projection.
  TestScanProjectedNested(/*fine_grained_selection=*/false);
}
TEST_P(TestParquetFileFormatScan, ScanRecordBatchReaderProjectedMissingCols) {
  TestScanProjectedMissingCols();
}
TEST_P(TestParquetFileFormatScan, ScanRecordBatchReaderWithVirtualColumn) {
  TestScanWithVirtualColumn();
}
TEST_P(TestParquetFileFormatScan, ScanRecordBatchReaderWithDuplicateColumn) {
  TestScanWithDuplicateColumn();
}
TEST_P(TestParquetFileFormatScan, ScanRecordBatchReaderWithDuplicateColumnError) {
  TestScanWithDuplicateColumnError();
}
TEST_P(TestParquetFileFormatScan, ScanWithPushdownNulls) { TestScanWithPushdownNulls(); }
TEST_P(TestParquetFileFormatScan, ScanRecordBatchReaderDictEncoded) {
  auto reader = GetRecordBatchReader(schema({field("utf8", utf8())}));
  auto source = GetFileSource(reader.get());

  SetSchema(reader->schema()->fields());
  SetFilter(literal(true));
  format_->reader_options.dict_columns = {"utf8"};
  ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));

  int64_t row_count = 0;
  Schema expected_schema({field("utf8", dictionary(int32(), utf8()))});

  for (auto maybe_batch : PhysicalBatches(fragment)) {
    ASSERT_OK_AND_ASSIGN(auto batch, maybe_batch);
    row_count += batch->num_rows();
    AssertSchemaEqual(*batch->schema(), expected_schema, /* check_metadata = */ false);
  }
  ASSERT_EQ(row_count, expected_rows());
}
TEST_P(TestParquetFileFormatScan, ScanRecordBatchReaderPreBuffer) {
  auto reader = GetRecordBatchReader(schema({field("f64", float64())}));
  auto source = GetFileSource(reader.get());

  SetSchema(reader->schema()->fields());
  SetFilter(literal(true));

  ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));
  auto fragment_scan_options = std::make_shared<ParquetFragmentScanOptions>();
  fragment_scan_options->arrow_reader_properties->set_pre_buffer(true);
  opts_->fragment_scan_options = fragment_scan_options;

  int64_t row_count = 0;
  for (auto maybe_batch : PhysicalBatches(fragment)) {
    ASSERT_OK_AND_ASSIGN(auto batch, maybe_batch);
    row_count += batch->num_rows();
  }
  ASSERT_EQ(row_count, expected_rows());
}
TEST_P(TestParquetFileFormatScan, PredicatePushdown) {
  // Given a number `n`, the arithmetic dataset creates n RecordBatches where
  // each RecordBatch is keyed by a unique integer in [1, n]. Let `rb_i` denote
  // the record batch keyed by `i`. `rb_i` is composed of `i` rows where all
  // values are a variant of `i`, e.g. {"i64": i, "u8": i, ... }.
  //
  // Thus the ArithmeticDataset(n) has n RecordBatches and the total number of
  // rows is n(n+1)/2.
  //
  // This test uses the Fragment directly, and so no post-filtering is
  // applied via ScanOptions' evaluator. Thus, counting the number of returned
  // rows and returned row groups is a good enough proxy to check if pushdown
  // predicate is working.

  constexpr int64_t kNumRowGroups = 16;
  constexpr int64_t kTotalNumRows = kNumRowGroups * (kNumRowGroups + 1) / 2;

  auto reader = ArithmeticDatasetFixture::GetRecordBatchReader(kNumRowGroups);
  auto source = GetFileSource(reader.get());

  SetSchema(reader->schema()->fields());
  ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));

  SetFilter(literal(true));
  CountRowsAndBatchesInScan(fragment, kTotalNumRows, kNumRowGroups);

  for (int64_t i = 1; i <= kNumRowGroups; i++) {
    SetFilter(equal(field_ref("i64"), literal(i)));
    CountRowsAndBatchesInScan(fragment, i, 1);
  }

  // Out of bound filters should skip all RowGroups.
  SetFilter(literal(false));
  CountRowsAndBatchesInScan(fragment, 0, 0);
  SetFilter(equal(field_ref("i64"), literal<int64_t>(kNumRowGroups + 1)));
  CountRowsAndBatchesInScan(fragment, 0, 0);
  SetFilter(equal(field_ref("i64"), literal<int64_t>(-1)));
  CountRowsAndBatchesInScan(fragment, 0, 0);
  // No rows match 1 and 2.
  SetFilter(and_(equal(field_ref("i64"), literal<int64_t>(1)),
                 equal(field_ref("u8"), literal<uint8_t>(2))));
  CountRowsAndBatchesInScan(fragment, 0, 0);

  SetFilter(or_(equal(field_ref("i64"), literal<int64_t>(2)),
                equal(field_ref("i64"), literal<int64_t>(4))));
  CountRowsAndBatchesInScan(fragment, 2 + 4, 2);

  SetFilter(less(field_ref("i64"), literal<int64_t>(6)));
  CountRowsAndBatchesInScan(fragment, 5 * (5 + 1) / 2, 5);

  SetFilter(greater_equal(field_ref("i64"), literal<int64_t>(6)));
  CountRowsAndBatchesInScan(fragment, kTotalNumRows - (5 * (5 + 1) / 2),
                            kNumRowGroups - 5);
}

TEST_P(TestParquetFileFormatScan, PredicatePushdownRowGroupFragments) {
  constexpr int64_t kNumRowGroups = 16;

  auto reader = ArithmeticDatasetFixture::GetRecordBatchReader(kNumRowGroups);
  auto source = GetFileSource(reader.get());

  SetSchema(reader->schema()->fields());
  ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));

  auto all_row_groups = ::arrow::internal::Iota(static_cast<int>(kNumRowGroups));
  CountRowGroupsInFragment(fragment, all_row_groups, literal(true));

  for (int i = 0; i < kNumRowGroups; ++i) {
    CountRowGroupsInFragment(fragment, {i}, equal(field_ref("i64"), literal(i + 1)));
  }

  // Out of bound filters should skip all RowGroups.
  CountRowGroupsInFragment(fragment, {}, literal(false));
  CountRowGroupsInFragment(fragment, {},
                           equal(field_ref("i64"), literal(kNumRowGroups + 1)));
  CountRowGroupsInFragment(fragment, {}, equal(field_ref("i64"), literal(-1)));

  // No rows match 1 and 2.
  CountRowGroupsInFragment(
      fragment, {},
      and_(equal(field_ref("i64"), literal(1)), equal(field_ref("u8"), literal(2))));
  CountRowGroupsInFragment(
      fragment, {},
      and_(equal(field_ref("i64"), literal(2)), equal(field_ref("i64"), literal(4))));

  CountRowGroupsInFragment(
      fragment, {1, 3},
      or_(equal(field_ref("i64"), literal(2)), equal(field_ref("i64"), literal(4))));

  auto set = ArrayFromJSON(int64(), "[2, 4]");
  CountRowGroupsInFragment(
      fragment, {1, 3},
      call("is_in", {field_ref("i64")}, compute::SetLookupOptions{set}));

  CountRowGroupsInFragment(fragment, {0, 1, 2, 3, 4}, less(field_ref("i64"), literal(6)));

  CountRowGroupsInFragment(fragment,
                           ::arrow::internal::Iota(5, static_cast<int>(kNumRowGroups)),
                           greater_equal(field_ref("i64"), literal(6)));

  CountRowGroupsInFragment(fragment, {5, 6},
                           and_(greater_equal(field_ref("i64"), literal(6)),
                                less(field_ref("i64"), literal(8))));

  // nested field reference
  CountRowGroupsInFragment(fragment, {0, 1, 2, 3, 4},
                           less(field_ref(FieldRef("struct", "i32")), literal(6)));
  CountRowGroupsInFragment(fragment, {1},
                           equal(field_ref(FieldRef("struct", "str")), literal("2")));
}

TEST_P(TestParquetFileFormatScan, ExplicitRowGroupSelection) {
  constexpr int64_t kNumRowGroups = 16;
  constexpr int64_t kTotalNumRows = kNumRowGroups * (kNumRowGroups + 1) / 2;

  auto reader = ArithmeticDatasetFixture::GetRecordBatchReader(kNumRowGroups);
  auto source = GetFileSource(reader.get());

  SetSchema(reader->schema()->fields());
  SetFilter(literal(true));

  auto row_groups_fragment = [&](std::vector<int> row_groups) {
    EXPECT_OK_AND_ASSIGN(auto fragment,
                         format_->MakeFragment(*source, literal(true),
                                               /*physical_schema=*/nullptr, row_groups));
    return fragment;
  };

  // select all row groups
  EXPECT_OK_AND_ASSIGN(auto all_row_groups_fragment,
                       format_->MakeFragment(*source, literal(true))
                           .Map([](std::shared_ptr<FileFragment> f) {
                             return checked_pointer_cast<ParquetFileFragment>(f);
                           }));

  EXPECT_EQ(all_row_groups_fragment->row_groups(), std::vector<int>{});

  ARROW_EXPECT_OK(all_row_groups_fragment->EnsureCompleteMetadata());
  CountRowsAndBatchesInScan(all_row_groups_fragment, kTotalNumRows, kNumRowGroups);

  // individual selection selects a single row group
  for (int i = 0; i < kNumRowGroups; ++i) {
    CountRowsAndBatchesInScan(row_groups_fragment({i}), i + 1, 1);
    EXPECT_EQ(row_groups_fragment({i})->row_groups(), std::vector<int>{i});
  }

  for (int i = 0; i < kNumRowGroups; ++i) {
    // conflicting selection/filter
    SetFilter(equal(field_ref("i64"), literal(i)));
    CountRowsAndBatchesInScan(row_groups_fragment({i}), 0, 0);
  }

  for (int i = 0; i < kNumRowGroups; ++i) {
    // identical selection/filter
    SetFilter(equal(field_ref("i64"), literal(i + 1)));
    CountRowsAndBatchesInScan(row_groups_fragment({i}), i + 1, 1);
  }

  SetFilter(greater(field_ref("i64"), literal(3)));
  CountRowsAndBatchesInScan(row_groups_fragment({2, 3, 4, 5}), 4 + 5 + 6, 3);

  ASSERT_OK_AND_ASSIGN(auto batch_gen,
                       row_groups_fragment({kNumRowGroups + 1})->ScanBatchesAsync(opts_));
  Status scan_status = CollectAsyncGenerator(batch_gen).status();

  EXPECT_RAISES_WITH_MESSAGE_THAT(
      IndexError,
      testing::HasSubstr("only has " + std::to_string(kNumRowGroups) + " row groups"),
      scan_status);
}

TEST_P(TestParquetFileFormatScan, PredicatePushdownRowGroupFragmentsUsingStringColumn) {
  auto table = TableFromJSON(schema({field("x", utf8())}),
                             {
                                 R"([{"x": "a"}])",
                                 R"([{"x": "b"}, {"x": "b"}])",
                                 R"([{"x": "c"}, {"x": "c"}, {"x": "c"}])",
                                 R"([{"x": "a"}, {"x": "b"}, {"x": "c"}, {"x": "d"}])",
                             });
  TableBatchReader reader(*table);
  auto source = GetFileSource(&reader);

  SetSchema(reader.schema()->fields());
  ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));

  CountRowGroupsInFragment(fragment, {0, 3}, equal(field_ref("x"), literal("a")));
}

TEST_P(TestParquetFileFormatScan, PredicatePushdownRowGroupFragmentsUsingDurationColumn) {
  // GH-37111: Parquet arrow stores writer schema and possible field_id in
  // key_value_metadata when store_schema enabled. When storing `arrow::duration`, it will
  // be stored as int64. This test ensures that dataset can parse the writer schema
  // correctly.
  auto table = TableFromJSON(schema({field("t", duration(TimeUnit::NANO))}),
                             {
                                 R"([{"t": 1}])",
                                 R"([{"t": 2}, {"t": 3}])",
                             });
  TableBatchReader table_reader(*table);
  ASSERT_OK_AND_ASSIGN(
      auto buffer,
      ParquetFormatHelper::Write(
          &table_reader, ArrowWriterProperties::Builder().store_schema()->build()));
  auto source = std::make_shared<FileSource>(buffer);
  SetSchema({field("t", duration(TimeUnit::NANO))});
  ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));

  auto expr = equal(field_ref("t"), literal(::arrow::DurationScalar(1, TimeUnit::NANO)));
  CountRowGroupsInFragment(fragment, {0}, expr);
}

TEST_P(TestParquetFileFormatScan,
       PredicatePushdownRowGroupFragmentsUsingTimestampColumn) {
  // GH-37799: Parquet arrow will change TimeUnit::SECOND to TimeUnit::MILLI
  // because parquet LogicalType doesn't support SECOND.
  for (auto time_unit : {TimeUnit::MILLI, TimeUnit::SECOND}) {
    auto table = TableFromJSON(schema({field("t", time32(time_unit))}),
                               {
                                   R"([{"t": 1}])",
                                   R"([{"t": 2}, {"t": 3}])",
                               });
    TableBatchReader table_reader(*table);
    ARROW_SCOPED_TRACE("time_unit=", time_unit);
    ASSERT_OK_AND_ASSIGN(
        auto source,
        ParquetFormatHelper::Write(
            &table_reader, ArrowWriterProperties::Builder().store_schema()->build())
            .As<FileSource>());
    SetSchema({field("t", time32(time_unit))});
    ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(source));

    auto expr = equal(field_ref("t"), literal(::arrow::Time32Scalar(1, time_unit)));
    CountRowGroupsInFragment(fragment, {0}, expr);
  }
}

// Tests projection with nested/indexed FieldRefs.
// https://github.com/apache/arrow/issues/35579
TEST_P(TestParquetFileFormatScan, ProjectWithNonNamedFieldRefs) {
  auto table_schema = schema(
      {field("info", struct_({field("name", utf8()),
                              field("data", struct_({field("amount", float64()),
                                                     field("percent", float32())}))}))});
  auto table = TableFromJSON(table_schema, {R"([
    {"info": {"name": "a", "data": {"amount": 10.3, "percent": 0.1}}},
    {"info": {"name": "b", "data": {"amount": 11.6, "percent": 0.2}}},
    {"info": {"name": "c", "data": {"amount": 12.9, "percent": 0.3}}},
    {"info": {"name": "d", "data": {"amount": 14.2, "percent": 0.4}}},
    {"info": {"name": "e", "data": {"amount": 15.5, "percent": 0.5}}},
    {"info": {"name": "f", "data": {"amount": 16.8, "percent": 0.6}}}])"});
  ASSERT_OK_AND_ASSIGN(auto expected_batch, table->CombineChunksToBatch());

  TableBatchReader reader(*table);
  SetSchema(reader.schema()->fields());

  auto source = GetFileSource(&reader);
  ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));

  std::vector<FieldRef> equivalent_refs = {
      FieldRef("info", "data", "percent"), FieldRef("info", 1, 1),
      FieldRef(0, 1, "percent"),           FieldRef(0, 1, 1),
      FieldRef(0, FieldRef("data", 1)),    FieldRef(FieldRef(0), FieldRef(1, 1)),
  };
  for (const auto& ref : equivalent_refs) {
    ARROW_SCOPED_TRACE("ref = ", ref.ToString());

    Project({field_ref(ref)}, {"value"});
    auto batch = SingleBatch(fragment);
    AssertBatchesEqual(*expected_batch, *batch);
  }
}

INSTANTIATE_TEST_SUITE_P(TestScan, TestParquetFileFormatScan,
                         ::testing::ValuesIn(TestFormatParams::Values()),
                         TestFormatParams::ToTestNameString);

TEST(TestParquetStatistics, NullMax) {
  auto field = ::arrow::field("x", float32());
  ASSERT_OK_AND_ASSIGN(std::string dir_string,
                       arrow::internal::GetEnvVar("PARQUET_TEST_DATA"));
  auto reader =
      parquet::ParquetFileReader::OpenFile(dir_string + "/nan_in_stats.parquet");
  auto statistics = reader->RowGroup(0)->metadata()->ColumnChunk(0)->statistics();
  auto stat_expression =
      ParquetFileFragment::EvaluateStatisticsAsExpression(*field, *statistics);
  EXPECT_EQ(stat_expression->ToString(), "(x >= 1)");
}

TEST(TestParquetStatistics, NoNullCount) {
  auto field = ::arrow::field("x", int32());
  auto parquet_node_ptr = ::parquet::schema::Int32("x", ::parquet::Repetition::REQUIRED);
  ::parquet::ColumnDescriptor descr(parquet_node_ptr, /*max_definition_level=*/1,
                                    /*max_repetition_level=*/0);

  auto int32_to_parquet_stats = [](int32_t v) {
    std::string value;
    value.resize(sizeof(int32_t));
    memcpy(value.data(), &v, sizeof(int32_t));
    return value;
  };
  {
    // Base case: when null_count is not set, the expression might contain null
    ::parquet::EncodedStatistics encoded_stats;
    encoded_stats.set_min(int32_to_parquet_stats(1));
    encoded_stats.set_max(int32_to_parquet_stats(100));
    encoded_stats.has_null_count = false;
    encoded_stats.all_null_value = false;
    encoded_stats.null_count = 0;
    auto stats = ::parquet::Statistics::Make(&descr, &encoded_stats, /*num_values=*/10);

    auto stat_expression =
        ParquetFileFragment::EvaluateStatisticsAsExpression(*field, *stats);
    ASSERT_TRUE(stat_expression.has_value());
    EXPECT_EQ(stat_expression->ToString(),
              "(((x >= 1) and (x <= 100)) or is_null(x, {nan_is_null=false}))");
  }
  {
    // Special case: when num_value is 0, it would return
    // "is_null".
    ::parquet::EncodedStatistics encoded_stats;
    encoded_stats.has_null_count = true;
    encoded_stats.null_count = 1;
    encoded_stats.all_null_value = true;
    auto stats = ::parquet::Statistics::Make(&descr, &encoded_stats, /*num_values=*/0);
    auto stat_expression =
        ParquetFileFragment::EvaluateStatisticsAsExpression(*field, *stats);
    ASSERT_TRUE(stat_expression.has_value());
    EXPECT_EQ(stat_expression->ToString(), "is_null(x, {nan_is_null=false})");

    encoded_stats.has_null_count = false;
    encoded_stats.all_null_value = false;
    stats = ::parquet::Statistics::Make(&descr, &encoded_stats, /*num_values=*/0);
    stat_expression = ParquetFileFragment::EvaluateStatisticsAsExpression(*field, *stats);
    ASSERT_TRUE(stat_expression.has_value());
    EXPECT_EQ(stat_expression->ToString(), "is_null(x, {nan_is_null=false})");
  }
}

TEST_F(TestParquetFileFormat, MultithreadedScanRegression) {
  // GH-38438: This test is similar to MultithreadedScan, but it try to use self
  // designed Executor and DelayedBufferReader to mock async execution to make
  // the state machine more complex.
  CustomizeScanOptionsWithThreadPool customize_io_context =
      [](ScanOptions& options, arrow::internal::ThreadPool* pool) {
        options.io_context = ::arrow::io::IOContext(::arrow::default_memory_pool(), pool);
      };
  TestMultithreadedRegression(customize_io_context);
}

TEST_F(TestParquetFileFormat, MultithreadedComputeRegression) {
  // GH-43694: Test similar situation as MultithreadedScanRegression but with
  // the customized CPU executor instead
  CustomizeScanOptionsWithThreadPool customize_cpu_executor =
      [](ScanOptions& options, arrow::internal::ThreadPool* pool) {
        options.cpu_executor = pool;
      };
  TestMultithreadedRegression(customize_cpu_executor);
}

}  // namespace dataset
}  // namespace arrow
