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
#include <limits>
#include <memory>
#include <numeric>
#include <thread>
#include <utility>
#include <vector>

#include "arrow/compute/api_scalar.h"
#include "arrow/compute/cast.h"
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
#include "arrow/testing/builder.h"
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
  auto physical = schema({field("x", utf8()), field("y", int32())});
  auto table = TableFromJSON(
      physical, {R"([["2009-01-01 12:00:00", 1], ["2009-01-03 12:00:00", 1]])",
                 R"([["2009-01-01 12:00:00", 2], ["2009-01-03 12:00:00", 2]])"});
  TableBatchReader reader(*table);
  auto source = GetFileSource(&reader);
  auto y = equal(field_ref("y"), literal(1));
  for (bool physical_first : {true, false}) {
    auto fragment = checked_pointer_cast<ParquetFileFragment>(MakeFragment(*source));
    auto count_strings = [&] {
      SetSchema(physical->fields());
      SetFilter(and_(less(field_ref("x"), literal("2010")), y));
      ASSERT_FINISHES_OK_AND_EQ(2, fragment->CountRows(opts_->filter, opts_));
    };
    if (physical_first) count_strings();

    SetSchema({field("x", timestamp(TimeUnit::SECOND)), physical->field(1)});
    auto cutoff = literal(TimestampScalar(1230854400, TimeUnit::SECOND));
    SetFilter(and_(less_equal(field_ref("x"), cutoff), y));
    ASSERT_OK_AND_ASSIGN(auto groups, fragment->SplitByRowGroup(opts_->filter));
    ASSERT_EQ(groups.size(), 1);
    EXPECT_EQ(checked_pointer_cast<ParquetFileFragment>(groups[0])->row_groups(),
              (std::vector<int>{0}));
    ScannerBuilder builder(opts_->dataset_schema, fragment, opts_);
    ASSERT_OK_AND_ASSIGN(auto scanner, builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto actual, scanner->ToTable());
    auto expected =
        TableFromJSON(opts_->dataset_schema, {R"([["2009-01-01 12:00:00", 1]])"});
    AssertTablesEqual(*expected, *actual, /*same_chunk_layout=*/false);

    if (!physical_first) count_strings();
  }
}

TEST_F(TestParquetFileFormat, PredicatePushdownTimestampSchemaChange) {
  struct Case {
    std::shared_ptr<DataType> physical, logical;
    const char* rows;
    int64_t upper_bound;
    const char* expected;
  };
  for (const auto& test :
       {Case{timestamp(TimeUnit::MILLI), timestamp(TimeUnit::MILLI, "UTC"),
             "[[1000], [2000]]", 1000, "[[1000]]"},
        Case{timestamp(TimeUnit::NANO), timestamp(TimeUnit::SECOND),
             "[[1000000000], [2000000000]]", 32503680000LL, "[[1], [2]]"}}) {
    auto table = TableFromJSON(schema({field("x", test.physical)}), {test.rows});
    TableBatchReader reader(*table);
    SetSchema({field("x", test.logical)});
    auto cutoff = literal(TimestampScalar(test.upper_bound, test.logical));
    SetFilter(less_equal(field_ref("x"), cutoff));
    ScannerBuilder builder(opts_->dataset_schema, MakeFragment(*GetFileSource(&reader)),
                           opts_);
    ASSERT_OK_AND_ASSIGN(auto scanner, builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto actual, scanner->ToTable());
    auto expected = TableFromJSON(opts_->dataset_schema, {test.expected});
    AssertTablesEqual(*expected, *actual, /*same_chunk_layout=*/false);
  }
}

TEST_F(TestParquetFileFormat, CastStatisticsMinMax) {
  struct Case {
    std::shared_ptr<DataType> physical, logical;
    const char* rows;
    const char* cutoff;
    bool prune = true;
    FieldRef ref = "x";
  };
  const char* numbers = "[[1], [2], [20], [21]]";
  const char* strings = R"([["a"], ["b"], ["x"], ["y"]])";
  for (const auto& test :
       {Case{int32(), int64(), numbers, "10", true, 0},
        Case{uint32(), int64(), numbers, "10"},
        Case{float32(), float64(), numbers, "10"},
        Case{int32(), float64(), numbers, "10"},
        Case{utf8(), large_utf8(), strings, R"("m")"},
        Case{binary(), large_binary(), strings, R"("m")"},
        Case{utf8(), binary(), strings, R"("m")"},
        Case{utf8(), utf8_view(), strings, R"("m")"},
        Case{large_utf8(), utf8_view(), strings, R"("m")"},
        Case{utf8_view(), utf8(), strings, R"("m")"},
        Case{utf8_view(), large_utf8(), strings, R"("m")"},
        Case{binary(), binary_view(), strings, R"("m")"},
        Case{large_binary(), binary_view(), strings, R"("m")"},
        Case{binary_view(), binary(), strings, R"("m")"},
        Case{binary_view(), large_binary(), strings, R"("m")"},
        Case{fixed_size_binary(2), large_binary(), R"([["aa"], ["bb"], ["xx"], ["yy"]])",
             R"("mm")"},
        Case{decimal128(10, 2), decimal128(12, 2),
             R"([["1.00"], ["2.00"], ["20.00"], ["21.00"]])", R"("10.00")"},
        Case{time32(TimeUnit::MILLI), time64(TimeUnit::MICRO), numbers, "10000"},
        Case{time64(TimeUnit::MICRO), time64(TimeUnit::NANO), numbers, "10000"},
        Case{timestamp(TimeUnit::MICRO, "UTC"), timestamp(TimeUnit::NANO, "UTC"), numbers,
             "10000"},
        Case{date32(), date64(), numbers, "864000000"},
        Case{date32(), timestamp(TimeUnit::MILLI), numbers, "864000000"},
        Case{int32(), int16(), numbers, "10", false},
        Case{int32(), uint64(), numbers, "10", false},
        Case{int64(), float64(), numbers, "10", false},
        Case{utf8_view(), large_binary(), strings, R"("m")", false},
        Case{time64(TimeUnit::MICRO), time32(TimeUnit::MILLI),
             "[[1000], [2000], [20000], [21000]]", "10", false},
        Case{date32(), timestamp(TimeUnit::MICRO), numbers, "864000000000", false}}) {
    SCOPED_TRACE(test.physical->ToString() + " -> " + test.logical->ToString());
    auto physical = schema({field("x", test.physical)});
    auto batch = RecordBatchFromJSON(physical, test.rows);
    ASSERT_OK(batch->ValidateFull());
    BatchIterator reader(physical, {batch->Slice(0, 2), batch->Slice(2)});
    auto props = ArrowWriterProperties::Builder().store_schema()->build();
    ASSERT_OK_AND_ASSIGN(auto buffer, ParquetFormatHelper::Write(&reader, props));
    auto fragment =
        checked_pointer_cast<ParquetFileFragment>(MakeFragment(FileSource(buffer)));
    ASSERT_OK_AND_ASSIGN(auto actual, fragment->ReadPhysicalSchema());
    AssertSchemaEqual(*physical, *actual);
    SetSchema({field("x", test.logical)});
    auto cutoff = literal(ScalarFromJSON(test.logical, test.cutoff));
    SetFilter(less(field_ref(test.ref), cutoff));
    ASSERT_OK_AND_ASSIGN(auto subset, fragment->Subset(opts_->filter));
    EXPECT_EQ(checked_pointer_cast<ParquetFileFragment>(subset)->row_groups(),
              test.prune ? std::vector<int>{0} : (std::vector<int>{0, 1}));
    auto expected = test.prune ? std::optional<int64_t>(2) : std::nullopt;
    ASSERT_FINISHES_OK_AND_EQ(expected, fragment->CountRows(opts_->filter, opts_));
  }
}

TEST_F(TestParquetFileFormat, CastStatisticsPreserveNulls) {
  auto physical = schema({field("x", utf8())});
  auto table = TableFromJSON(
      physical,
      {"[[null], [null]]", R"([["2009-01-01"], ["2009-01-03"], ["2009-01-04"]])"});
  TableBatchReader reader(*table);
  ASSERT_OK_AND_ASSIGN(auto buffer, ParquetFormatHelper::Write(&reader));
  auto input = std::make_shared<io::BufferReader>(buffer);
  std::shared_ptr<io::TrackedRandomAccessFile> tracked =
      io::TrackedRandomAccessFile::Make(input.get());
  auto fragment =
      checked_pointer_cast<ParquetFileFragment>(MakeFragment(FileSource(tracked)));
  SetSchema({field("x", timestamp(TimeUnit::SECOND))});
  for (bool nulls : {true, false}) {
    SetFilter(nulls ? is_null(field_ref("x")) : is_valid(field_ref("x")));
    ASSERT_OK_AND_ASSIGN(auto subset, fragment->Subset(opts_->filter));
    EXPECT_EQ(checked_pointer_cast<ParquetFileFragment>(subset)->row_groups(),
              (std::vector<int>{nulls ? 0 : 1}));
    ASSERT_FINISHES_OK_AND_EQ(nulls ? 2 : 3, fragment->CountRows(opts_->filter, opts_));
  }
  ScannerBuilder builder(opts_->dataset_schema, fragment, opts_);
  ASSERT_OK_AND_ASSIGN(auto scanner, builder.Finish());
  tracked->ResetStats();
  ASSERT_OK_AND_ASSIGN(auto count, scanner->CountRows());
  EXPECT_EQ(count, 3);
  EXPECT_EQ(tracked->num_reads(), 0);

  ASSERT_OK_AND_ASSIGN(auto combined, table->CombineChunks());
  TableBatchReader mixed(*combined);
  auto mixed_fragment = MakeFragment(*GetFileSource(&mixed));
  ASSERT_FINISHES_OK_AND_EQ(std::nullopt,
                            mixed_fragment->CountRows(opts_->filter, opts_));
}

TEST_F(TestParquetFileFormat, CastStatisticsPreserveNaNOptions) {
  auto physical = schema({field("x", utf8())});
  auto table = TableFromJSON(physical, {R"([["NaN"], ["NaN"]])", R"([["1"]])"});
  TableBatchReader reader(*table);
  auto source = GetFileSource(&reader);
  for (auto type : {float64(), dictionary(int32(), float64())}) {
    auto fragment = MakeFragment(*source);
    SetSchema({field("x", type)});
    SetFilter(is_null(field_ref("x")));
    ASSERT_FINISHES_OK_AND_EQ(0, fragment->CountRows(opts_->filter, opts_));
    auto filter = is_null(field_ref("x"), /*nan_is_null=*/true);
    SetFilter(filter);
    ASSERT_FINISHES_OK_AND_EQ(std::nullopt, fragment->CountRows(opts_->filter, opts_));
    ScannerBuilder builder(opts_->dataset_schema, fragment, opts_);
    ASSERT_OK_AND_ASSIGN(auto scanner, builder.Finish());
    ASSERT_OK_AND_ASSIGN(auto count, scanner->CountRows());
    ASSERT_OK_AND_ASSIGN(auto actual, scanner->ToTable());
    EXPECT_EQ(actual->num_rows(), 2);
    EXPECT_EQ(count, actual->num_rows());
    if (type->id() == Type::DOUBLE) {
      ASSERT_OK(builder.Filter(not_(filter)));
      ASSERT_OK_AND_ASSIGN(auto inverse, builder.Finish());
      ASSERT_OK_AND_ASSIGN(auto rest, inverse->ToTable());
      AssertTablesEqual(*TableFromJSON(opts_->dataset_schema, {"[[1]]"}), *rest,
                        /*same_chunk_layout=*/false);
    }
  }
}

TEST_F(TestParquetFileFormat, PredicatePushdownWithFloatNarrowing) {
  auto physical = schema({field("x", float64())});
  auto table =
      TableFromJSON(physical, {"[[0.5], [0.75]]", "[[1.0000000001], [1.0000000002]]"});
  TableBatchReader reader(*table);
  SetSchema({field("x", float32())});
  // Both values in the second group round to the inclusive boundary.
  SetFilter(less_equal(field_ref("x"), literal(1.0F)));
  ScannerBuilder builder(opts_->dataset_schema, MakeFragment(*GetFileSource(&reader)),
                         opts_);
  ASSERT_OK_AND_ASSIGN(auto scanner, builder.Finish());
  ASSERT_OK_AND_ASSIGN(auto count, scanner->CountRows());
  EXPECT_EQ(count, 4);
  ASSERT_OK_AND_ASSIGN(auto actual, scanner->ToTable());
  auto expected = TableFromJSON(opts_->dataset_schema, {"[[0.5], [0.75], [1.0], [1.0]]"});
  AssertTablesEqual(*expected, *actual, /*same_chunk_layout=*/false);
}

TEST_F(TestParquetFileFormat, MissingColumnStatistics) {
  SetSchema({field("x", int32()), field("y", int32())});
  auto table =
      TableFromJSON(opts_->dataset_schema, {"[[1, 1], [2, 2]]", "[[20, 20], [21, 21]]"});
  auto sink = CreateOutputStream(default_memory_pool());
  auto properties = WriterProperties::Builder().disable_statistics("x")->build();
  ASSERT_OK(WriteTable(*table, default_memory_pool(), sink, 2, properties));
  ASSERT_OK_AND_ASSIGN(auto buffer, sink->Finish());
  auto fragment =
      checked_pointer_cast<ParquetFileFragment>(MakeFragment(FileSource(buffer)));
  auto x = less(field_ref("x"), literal(10));
  auto y = less(field_ref("y"), literal(10));
  SetFilter(x);
  ASSERT_FINISHES_OK_AND_EQ(std::nullopt, fragment->CountRows(opts_->filter, opts_));
  SetFilter(and_(x, y));
  ASSERT_OK_AND_ASSIGN(auto subset, fragment->Subset(opts_->filter));
  EXPECT_EQ(checked_pointer_cast<ParquetFileFragment>(subset)->row_groups(),
            (std::vector<int>{0}));
  SetFilter(y);
  ASSERT_FINISHES_OK_AND_EQ(2, fragment->CountRows(opts_->filter, opts_));
}

TEST_F(TestParquetFileFormat, CombinedStatisticsRespectColumnsAndTypes) {
  auto physical = schema({field("x", int32()), field("y", int32()), field("z", int32())});
  auto table =
      TableFromJSON(physical, {"[[1, 1, 1], [1, 2, 2]]", "[[20, 1, 1], [20, 2, 2]]"});
  TableBatchReader reader(*table);
  auto fragment = MakeFragment(*GetFileSource(&reader));
  auto xy = and_(less(field_ref("x"), literal(10)), less(field_ref("y"), literal(10)));
  SetSchema(physical->fields());
  SetFilter(xy);
  ASSERT_FINISHES_OK_AND_EQ(2, fragment->CountRows(opts_->filter, opts_));
  SetSchema({field("x", int16()), physical->field(1), physical->field(2)});
  SetFilter(xy);
  ASSERT_FINISHES_OK_AND_EQ(std::nullopt, fragment->CountRows(opts_->filter, opts_));
  SetSchema(physical->fields());
  SetFilter(xy);
  ASSERT_FINISHES_OK_AND_EQ(2, fragment->CountRows(opts_->filter, opts_));
  SetFilter(and_(less(field_ref("y"), literal(10)), less(field_ref("z"), literal(10))));
  ASSERT_FINISHES_OK_AND_EQ(4, fragment->CountRows(opts_->filter, opts_));
}

TEST_F(TestParquetFileFormat, ClearCachedMetadataClearsStatistics) {
  auto mock_fs = std::make_shared<fs::internal::MockFileSystem>(fs::kNoTime);
  SetSchema({field("x", int32()), field("y", int32())});
  auto write_file = [&](const char* rows) -> Status {
    auto table = TableFromJSON(opts_->dataset_schema, {rows});
    TableBatchReader reader(*table);
    ARROW_ASSIGN_OR_RAISE(auto buffer, ParquetFormatHelper::Write(&reader));
    return mock_fs->CreateFile("/cached.parquet", static_cast<std::string_view>(*buffer));
  };
  ASSERT_OK(write_file("[[1, 1], [2, 2]]"));
  auto fragment = MakeFragment(FileSource("/cached.parquet", mock_fs));
  SetFilter(
      and_(greater(field_ref("x"), literal(8)), greater(field_ref("y"), literal(8))));
  ASSERT_FINISHES_OK_AND_EQ(0, fragment->CountRows(opts_->filter, opts_));
  ASSERT_OK(fragment->ClearCachedMetadata());
  ASSERT_OK(write_file("[[10, 10], [20, 20]]"));
  ASSERT_FINISHES_OK_AND_EQ(2, fragment->CountRows(opts_->filter, opts_));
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

TEST_F(TestParquetFileFormat, PredicatePushdownWithReorderedIntegerFields) {
  auto physical = schema({field("other", int32()), field("x", int32())});
  auto table =
      TableFromJSON(physical, {"[[100, 1], [100, 2], [100, 3]]", "[[0, 20], [0, 21]]"});
  TableBatchReader reader(*table);
  auto fragment =
      checked_pointer_cast<ParquetFileFragment>(MakeFragment(*GetFileSource(&reader)));
  SetSchema({physical->field(1), physical->field(0)});
  for (auto ref : {FieldRef(0), FieldRef("x"), FieldRef(0)}) {
    SetFilter(less(field_ref(ref), literal(10)));
    ASSERT_FINISHES_OK_AND_EQ(3, fragment->CountRows(opts_->filter, opts_));
  }
  ScannerBuilder builder(opts_->dataset_schema, fragment, opts_);
  ASSERT_OK_AND_ASSIGN(auto scanner, builder.Finish());
  ASSERT_OK_AND_ASSIGN(auto actual, scanner->ToTable());
  auto expected =
      TableFromJSON(opts_->dataset_schema, {"[[1, 100], [2, 100], [3, 100]]"});
  AssertTablesEqual(*expected, *actual, /*same_chunk_layout=*/false);

  // Position zero exists in the file, but the logical field at that position does not.
  SetSchema({field("extra", int32()), physical->field(0), physical->field(1)});
  auto filter = is_null(field_ref(0));
  auto* logical = opts_->dataset_schema.get();
  ASSERT_RAISES(Invalid, fragment->Subset(filter, logical));
  SetFilter(filter);
  ASSERT_FINISHES_OK_AND_EQ(std::nullopt, fragment->CountRows(opts_->filter, opts_));
  ASSERT_OK_AND_ASSIGN(auto groups, fragment->SplitByRowGroup(opts_->filter, logical));
  EXPECT_EQ(groups.size(), 2);
}

TEST_F(TestParquetFileFormat, AmbiguousFieldReferenceDoesNotCacheStatistics) {
  auto x = field("x", int32());
  auto s = field("s", struct_({field("other", int32()), x}));
  auto physical = schema({s});
  auto table = TableFromJSON(physical, {"[[[0, 1]]]", "[[[0, 20]]]"});
  TableBatchReader reader(*table);
  auto fragment = MakeFragment(*GetFileSource(&reader));
  auto duplicate_child = schema({field("s", struct_({x, x}))});
  for (auto logical : {schema({s, s}), physical, duplicate_child, physical}) {
    opts_->dataset_schema = logical;
    SetFilter(less(field_ref(FieldRef(0, 1)), literal(10)));
    auto expected = logical == physical ? std::optional<int64_t>(1) : std::nullopt;
    ASSERT_FINISHES_OK_AND_EQ(expected, fragment->CountRows(opts_->filter, opts_));
  }
}

TEST_F(TestParquetFileFormat, CountRowsWithExcludedPartition) {
  auto table = TableFromJSON(schema({field("y", int32())}), {"[[1]]"});
  TableBatchReader reader(*table);
  auto part = field_ref("part");
  auto fragment = MakeFragment(*GetFileSource(&reader), equal(part, literal(1)));
  SetSchema({field("y", int32()), field("part", int32())});
  SetFilter(equal(part, literal(2)));
  // FileFragment short-circuits excluded partitions before reaching the format.
  ASSERT_FINISHES_OK_AND_EQ(0, format_->CountRows(fragment, opts_->filter, opts_));
}

TEST_F(TestParquetFileFormat, DuplicatePhysicalParentNamesSkipStatistics) {
  auto first = field("d", struct_({field("u", int32())}));
  auto second = field("d", struct_({field("x", int32())}));
  auto y = field("y", int32());
  auto physical = schema({field("s", struct_({first, second})), y});
  auto table = TableFromJSON(
      physical, {R"([[[{"u":null},{"x":1}],1]])", R"([[[{"u":null},{"x":2}],2]])"});
  TableBatchReader reader(*table);
  auto fragment =
      checked_pointer_cast<ParquetFileFragment>(MakeFragment(*GetFileSource(&reader)));
  SetSchema({field("s", struct_({second})), y});
  auto* logical = opts_->dataset_schema.get();
  // Only one s.d.x exists, but d is ambiguous. The bounds for y are independent.
  auto filter = is_null(field_ref(FieldRef(0, 0, 0)));
  SetFilter(filter);
  ASSERT_OK_AND_ASSIGN(auto all, fragment->Subset(opts_->filter, logical));
  EXPECT_EQ(checked_pointer_cast<ParquetFileFragment>(all)->row_groups(),
            (std::vector<int>{0, 1}));
  SetFilter(and_(filter, less(field_ref("y"), literal(2))));
  ASSERT_OK_AND_ASSIGN(auto subset, fragment->Subset(opts_->filter, logical));
  EXPECT_EQ(checked_pointer_cast<ParquetFileFragment>(subset)->row_groups(),
            (std::vector<int>{0}));
}

TEST_F(TestParquetFileFormat, DuplicatePhysicalNames) {
  auto x = field("x", int32());
  auto physical = schema({x, x, field("y", int32())});
  auto table = TableFromJSON(physical, {"[[1, 20, 7]]", "[[20, 1, 8]]"});
  TableBatchReader reader(*table);
  auto fragment =
      checked_pointer_cast<ParquetFileFragment>(MakeFragment(*GetFileSource(&reader)));
  SetSchema({x, physical->field(2)});
  SetFilter(less(field_ref("x"), literal(10)));
  EXPECT_FINISHES_AND_RAISES_WITH_MESSAGE_THAT(Invalid,
                                               testing::HasSubstr("Multiple matches"),
                                               fragment->CountRows(opts_->filter, opts_));

  // Use the unfiltered projection to identify which x supplies the matching y.
  SetFilter(literal(true));
  ScannerBuilder builder(opts_->dataset_schema, fragment, opts_);
  ASSERT_OK_AND_ASSIGN(auto unfiltered, builder.Finish());
  ASSERT_OK_AND_ASSIGN(auto all, unfiltered->ToTable());
  ASSERT_OK_AND_ASSIGN(auto first, all->column(0)->GetScalar(0));
  SetFilter(less(field_ref(0), literal(10)));
  ASSERT_FINISHES_OK_AND_EQ(std::nullopt, fragment->CountRows(opts_->filter, opts_));
  auto* logical = opts_->dataset_schema.get();
  ASSERT_OK_AND_ASSIGN(auto groups, fragment->SplitByRowGroup(opts_->filter, logical));
  EXPECT_EQ(groups.size(), 2);
  ASSERT_OK_AND_ASSIGN(auto scanner, builder.Finish());
  ASSERT_OK_AND_ASSIGN(auto actual, scanner->ToTable());
  ASSERT_EQ(actual->num_rows(), 1);
  ASSERT_OK_AND_ASSIGN(auto y, actual->column(1)->GetScalar(0));
  const int expected_y = first->Equals(Int32Scalar(1)) ? 7 : 8;
  EXPECT_TRUE(y->Equals(Int32Scalar(expected_y))) << y->ToString();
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

  // Check which row groups of `fragment` a scan with `filter` reads
  void ExpectRowGroupsRead(const std::shared_ptr<Fragment>& fragment,
                           compute::Expression filter,
                           const std::vector<int>& expected_row_groups) {
    SetFilter(std::move(filter));
    auto parquet_fragment = checked_pointer_cast<ParquetFileFragment>(fragment);
    ASSERT_OK_AND_ASSIGN(auto fragments, parquet_fragment->SplitByRowGroup(opts_->filter))
    std::vector<int> row_groups;
    for (const auto& split : fragments) {
      const auto& read = checked_pointer_cast<ParquetFileFragment>(split)->row_groups();
      row_groups.insert(row_groups.end(), read.begin(), read.end());
    }
    EXPECT_EQ(row_groups, expected_row_groups);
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

TEST_P(TestParquetFileFormatScan, PredicatePushdownRowGroupFragmentsLargeIsIn) {
  // Row group i holds i64 == 10 * i, ..., 10 * i + 9 and a null, so that its
  // statistics yield (i64 >= min and i64 <= max) or is_null(i64).
  constexpr int kNumRowGroups = 8;
  auto dataset_schema = schema({field("i64", int64())});
  std::vector<std::shared_ptr<RecordBatch>> batches;
  for (int i = 0; i < kNumRowGroups; ++i) {
    std::vector<int64_t> values(11);
    std::iota(values.begin(), values.end(), 10 * i);
    std::vector<bool> valid(values.size(), true);
    valid.back() = false;
    std::shared_ptr<Array> array;
    ArrayFromVector<Int64Type, int64_t>(valid, values, &array);
    batches.push_back(RecordBatch::Make(dataset_schema, array->length(), {array}));
  }
  ASSERT_OK_AND_ASSIGN(auto reader,
                       RecordBatchReader::Make(std::move(batches), dataset_schema));
  auto source = GetFileSource(reader.get());
  SetSchema(dataset_schema->fields());
  ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));

  auto expect_row_groups = [&](compute::Expression filter,
                               const std::vector<int>& expected_row_groups) {
    ExpectRowGroupsRead(fragment, std::move(filter), expected_row_groups);
  };
  using compute::SetLookupOptions;
  auto make_set = [](std::vector<int64_t> values, bool with_null = false) {
    std::vector<bool> valid(values.size(), true);
    if (with_null) {
      values.push_back(0);
      valid.push_back(false);
    }
    std::shared_ptr<Array> array;
    ArrayFromVector<Int64Type, int64_t>(valid, values, &array);
    return array;
  };
  auto is_in = [](std::shared_ptr<Array> set,
                  SetLookupOptions::NullMatchingBehavior behavior =
                      SetLookupOptions::MATCH) {
    return call("is_in", {field_ref("i64")}, SetLookupOptions{std::move(set), behavior});
  };

  // A value set longer than the exact simplification threshold whose hull [0, 79]
  // spans every row group but which contains no value in [20, 39]. Only the row
  // groups holding a value of the set are read.
  std::vector<int64_t> values(60);
  std::iota(values.begin(), values.begin() + 20, 0);
  std::iota(values.begin() + 20, values.end(), 40);
  const std::vector<int> matching = {0, 1, 4, 5, 6, 7};
  const auto all = ::arrow::internal::Iota(kNumRowGroups);
  expect_row_groups(is_in(make_set(values)), matching);

  // Values beyond the data select nothing.
  std::vector<int64_t> beyond(100);
  std::iota(beyond.begin(), beyond.end(), 1000);
  expect_row_groups(is_in(make_set(beyond)), {});

  // Values cast from a narrower type are handled too.
  ASSERT_OK_AND_ASSIGN(auto int32_set, compute::Cast(*make_set(values), int32()));
  expect_row_groups(is_in(int32_set), matching);

  // Combined with other predicates.
  expect_row_groups(
      and_(is_in(make_set(values)), less(field_ref("i64"), literal<int64_t>(50))),
      {0, 1, 4});

  // Only a null in a MATCH value set matches the nulls in every row group; nulls
  // which produce null rather than false are pruned too.
  for (auto behavior : {SetLookupOptions::MATCH, SetLookupOptions::SKIP,
                        SetLookupOptions::EMIT_NULL, SetLookupOptions::INCONCLUSIVE}) {
    SCOPED_TRACE(behavior);
    expect_row_groups(is_in(make_set(values), behavior), matching);
    expect_row_groups(is_in(make_set(values, /*with_null=*/true), behavior),
                      behavior == SetLookupOptions::MATCH ? all : matching);
  }

  // Comparisons and small value sets are pruned against the same statistics.
  expect_row_groups(greater(field_ref("i64"), literal<int64_t>(100)), {});
  expect_row_groups(less(field_ref("i64"), literal<int64_t>(10)), {0});
  expect_row_groups(is_null(field_ref("i64")), all);
  auto small_set = ArrayFromJSON(int64(), "[5, 25]");
  expect_row_groups(is_in(small_set), {0, 2});
  expect_row_groups(and_(is_in(small_set), is_valid(field_ref("i64"))), {0, 2});
}

TEST_P(TestParquetFileFormatScan, PredicatePushdownNullableFloatRangeWithNaN) {
  SetSchema({field("x", float64())});
  auto batch = RecordBatchFromJSON(opts_->dataset_schema, "[[1], [2], [NaN], [null]]");
  ASSERT_OK_AND_ASSIGN(auto reader, RecordBatchReader::Make({batch}));
  ASSERT_OK_AND_ASSIGN(auto fragment,
                       format_->MakeFragment(*GetFileSource(reader.get())));

  // The statistics ignore NaN, so the range only decides a comparison the way it
  // evaluates for NaN. No row is greater than 100, NaN included.
  auto x = field_ref("x");
  ExpectRowGroupsRead(fragment, greater(x, literal(100.0)), {});
  // The NaN row matches the first filter; every non-null row matches the second.
  ExpectRowGroupsRead(fragment, not_(greater(x, literal(0.0))), {0});
  auto nan = literal(std::numeric_limits<double>::quiet_NaN());
  ExpectRowGroupsRead(fragment, not_(less(x, nan)), {0});
}

TEST_P(TestParquetFileFormatScan, PredicatePushdownColumnReadAsAnotherType) {
  // The statistics of a row group are in the type the column is stored as, while the
  // filter is bound to the dataset schema, which may read the column as another type.
  // The statistics of row groups with nulls are only used where the two types are
  // the same, so that these row groups are read as they were before.
  auto expect_row_groups = [&](const std::shared_ptr<Array>& stored,
                               const std::shared_ptr<DataType>& read_as,
                               compute::Expression filter,
                               const std::vector<int>& expected_row_groups) {
    auto physical_schema = schema({field("x", stored->type())});
    ASSERT_OK_AND_ASSIGN(
        auto reader, RecordBatchReader::Make(
                         {RecordBatch::Make(physical_schema, stored->length(), {stored})},
                         physical_schema));
    auto source = GetFileSource(reader.get());
    SetSchema({field("x", read_as)});
    ASSERT_OK_AND_ASSIGN(auto fragment, format_->MakeFragment(*source));
    ExpectRowGroupsRead(fragment, std::move(filter), expected_row_groups);
  };
  auto x = field_ref("x");

  // int32 read as int64, with a null
  expect_row_groups(ArrayFromJSON(int32(), "[1, 2, 3, null]"), int64(),
                    greater(x, literal<int64_t>(100)), {0});

  // string read as int64: the statistics order the strings ("10" <= x <= "9") and
  // say nothing about the integers they are read as
  expect_row_groups(ArrayFromJSON(utf8(), R"(["10", "5", "9", "100", null])"), int64(),
                    equal(x, literal<int64_t>(5)), {0});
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
