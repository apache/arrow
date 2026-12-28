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

#include "gmock/gmock.h"
#include "gtest/gtest.h"

#include <algorithm>
#include <bit>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <set>
#include <sstream>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "arrow/array/array_nested.h"
#include "arrow/array/builder_binary.h"
#include "arrow/array/builder_decimal.h"
#include "arrow/array/builder_dict.h"
#include "arrow/array/builder_nested.h"
#include "arrow/array/builder_primitive.h"
#include "arrow/chunked_array.h"
#include "arrow/compute/api.h"
#include "arrow/extension/json.h"
#include "arrow/io/api.h"
#include "arrow/memory_pool.h"
#include "arrow/record_batch.h"
#include "arrow/scalar.h"
#include "arrow/table.h"
#include "arrow/testing/builder.h"
#include "arrow/testing/extension_type.h"
#include "arrow/testing/gtest_util.h"
#include "arrow/testing/random.h"
#include "arrow/testing/util.h"
#include "arrow/type_fwd.h"
#include "arrow/type_traits.h"
#include "arrow/util/bitmap_builders.h"
#include "arrow/util/checked_cast.h"
#include "arrow/util/config.h"  // for ARROW_CSV and PARQUET_REQUIRE_ENCRYPTION
#include "arrow/util/decimal.h"
#include "arrow/util/future.h"
#include "arrow/util/key_value_metadata.h"
#include "arrow/util/logging_internal.h"
#include "arrow/util/range.h"

#ifdef ARROW_CSV
#  include "arrow/csv/api.h"
#endif

#include "parquet/api/reader.h"
#include "parquet/api/writer.h"

#include "parquet/arrow/fuzz_internal.h"
#include "parquet/arrow/parquet_file.h"
#include "parquet/arrow/reader.h"
#include "parquet/arrow/reader_internal.h"
#include "parquet/arrow/schema.h"
#include "parquet/arrow/test_util.h"
#include "parquet/arrow/writer.h"
#include "parquet/column_writer.h"
#include "parquet/file_writer.h"
#include "parquet/properties.h"
#include "parquet/test_util.h"
#include "parquet/types.h"

using arrow::Array;
using arrow::ArrayData;
using arrow::ArrayFromJSON;
using arrow::ArrayVector;
using arrow::ArrayVisitor;
using arrow::Buffer;
using arrow::ChunkedArray;
using arrow::DataType;
using arrow::Datum;
using arrow::DecimalType;
using arrow::default_memory_pool;
using arrow::DictionaryArray;
using arrow::ListArray;
using arrow::PrimitiveArray;
using arrow::ResizableBuffer;
using arrow::Result;
using arrow::Scalar;
using arrow::Status;
using arrow::Table;
using arrow::TimeUnit;
using arrow::compute::DictionaryEncode;
using arrow::internal::checked_cast;
using arrow::internal::checked_pointer_cast;
using arrow::internal::Iota;
using arrow::io::BufferReader;

using arrow::randint;
using arrow::random_is_valid;

using ArrowId = ::arrow::Type;
using ParquetType = parquet::Type;

using parquet::arrow::FromParquetSchema;
using parquet::schema::GroupNode;
using parquet::schema::NodePtr;
using parquet::schema::PrimitiveNode;

namespace parquet {
namespace arrow {

static constexpr int SMALL_SIZE = 100;
#ifdef PARQUET_VALGRIND
static constexpr int LARGE_SIZE = 1000;
#else
static constexpr int LARGE_SIZE = 10000;
#endif

static constexpr uint32_t kDefaultSeed = 0;

struct ListCase {
  ::arrow::Type::type type_id;
  std::function<std::shared_ptr<::arrow::DataType>(std::shared_ptr<::arrow::Field>)>
      type_factory;
};

static const std::vector<ListCase> kListCases = {
    {::arrow::Type::LIST,
     [](std::shared_ptr<::arrow::Field> field) { return ::arrow::list(field); }},
    {::arrow::Type::LARGE_LIST,
     [](std::shared_ptr<::arrow::Field> field) { return ::arrow::large_list(field); }},
};

std::shared_ptr<const LogicalType> get_logical_type(const DataType& type) {
  switch (type.id()) {
    case ArrowId::UINT8:
      return LogicalType::Int(8, false);
    case ArrowId::INT8:
      return LogicalType::Int(8, true);
    case ArrowId::UINT16:
      return LogicalType::Int(16, false);
    case ArrowId::INT16:
      return LogicalType::Int(16, true);
    case ArrowId::UINT32:
      return LogicalType::Int(32, false);
    case ArrowId::INT32:
      return LogicalType::Int(32, true);
    case ArrowId::UINT64:
      return LogicalType::Int(64, false);
    case ArrowId::INT64:
      return LogicalType::Int(64, true);
    case ArrowId::STRING:
      return LogicalType::String();
    case ArrowId::DATE32:
      return LogicalType::Date();
    case ArrowId::DATE64:
      return LogicalType::Date();
    case ArrowId::HALF_FLOAT:
      return LogicalType::Float16();
    case ArrowId::TIMESTAMP: {
      const auto& ts_type = static_cast<const ::arrow::TimestampType&>(type);
      const bool adjusted_to_utc = !(ts_type.timezone().empty());
      switch (ts_type.unit()) {
        case TimeUnit::MILLI:
          return LogicalType::Timestamp(adjusted_to_utc, LogicalType::TimeUnit::MILLIS);
        case TimeUnit::MICRO:
          return LogicalType::Timestamp(adjusted_to_utc, LogicalType::TimeUnit::MICROS);
        case TimeUnit::NANO:
          return LogicalType::Timestamp(adjusted_to_utc, LogicalType::TimeUnit::NANOS);
        default:
          DCHECK(false)
              << "Only MILLI, MICRO, and NANO units supported for Arrow TIMESTAMP.";
      }
      break;
    }
    case ArrowId::TIME32:
      return LogicalType::Time(false, LogicalType::TimeUnit::MILLIS);
    case ArrowId::TIME64: {
      const auto& tm_type = static_cast<const ::arrow::TimeType&>(type);
      switch (tm_type.unit()) {
        case TimeUnit::MICRO:
          return LogicalType::Time(false, LogicalType::TimeUnit::MICROS);
        case TimeUnit::NANO:
          return LogicalType::Time(false, LogicalType::TimeUnit::NANOS);
        default:
          DCHECK(false) << "Only MICRO and NANO units supported for Arrow TIME64.";
      }
      break;
    }
    case ArrowId::DICTIONARY: {
      const ::arrow::DictionaryType& dict_type =
          static_cast<const ::arrow::DictionaryType&>(type);
      return get_logical_type(*dict_type.value_type());
    }
    case ArrowId::DECIMAL128: {
      const auto& dec_type = static_cast<const ::arrow::Decimal128Type&>(type);
      return LogicalType::Decimal(dec_type.precision(), dec_type.scale());
    }
    case ArrowId::DECIMAL256: {
      const auto& dec_type = static_cast<const ::arrow::Decimal256Type&>(type);
      return LogicalType::Decimal(dec_type.precision(), dec_type.scale());
    }

    default:
      break;
  }
  return LogicalType::None();
}

ParquetType::type get_physical_type(const DataType& type) {
  switch (type.id()) {
    case ArrowId::BOOL:
      return ParquetType::BOOLEAN;
    case ArrowId::UINT8:
    case ArrowId::INT8:
    case ArrowId::UINT16:
    case ArrowId::INT16:
    case ArrowId::UINT32:
    case ArrowId::INT32:
      return ParquetType::INT32;
    case ArrowId::UINT64:
    case ArrowId::INT64:
      return ParquetType::INT64;
    case ArrowId::FLOAT:
      return ParquetType::FLOAT;
    case ArrowId::DOUBLE:
      return ParquetType::DOUBLE;
    case ArrowId::BINARY:
    case ArrowId::LARGE_BINARY:
      return ParquetType::BYTE_ARRAY;
    case ArrowId::STRING:
    case ArrowId::LARGE_STRING:
      return ParquetType::BYTE_ARRAY;
    case ArrowId::FIXED_SIZE_BINARY:
    case ArrowId::DECIMAL128:
    case ArrowId::DECIMAL256:
    case ArrowId::HALF_FLOAT:
      return ParquetType::FIXED_LEN_BYTE_ARRAY;
    case ArrowId::DATE32:
      return ParquetType::INT32;
    case ArrowId::DATE64:
      // Convert to date32 internally
      return ParquetType::INT32;
    case ArrowId::TIME32:
      return ParquetType::INT32;
    case ArrowId::TIME64:
      return ParquetType::INT64;
    case ArrowId::TIMESTAMP:
      return ParquetType::INT64;
    case ArrowId::DICTIONARY: {
      const ::arrow::DictionaryType& dict_type =
          static_cast<const ::arrow::DictionaryType&>(type);
      return get_physical_type(*dict_type.value_type());
    }
    default:
      break;
  }
  DCHECK(false) << "cannot reach this code";
  return ParquetType::INT32;
}

template <typename TestType>
struct test_traits {};

template <>
struct test_traits<::arrow::BooleanType> {
  static constexpr ParquetType::type parquet_enum = ParquetType::BOOLEAN;
  static const uint8_t value;
};

const uint8_t test_traits<::arrow::BooleanType>::value(1);

template <>
struct test_traits<::arrow::UInt8Type> {
  static constexpr ParquetType::type parquet_enum = ParquetType::INT32;
  static const uint8_t value;
};

const uint8_t test_traits<::arrow::UInt8Type>::value(64);

template <>
struct test_traits<::arrow::Int8Type> {
  static constexpr ParquetType::type parquet_enum = ParquetType::INT32;
  static const int8_t value;
};

const int8_t test_traits<::arrow::Int8Type>::value(-64);

template <>
struct test_traits<::arrow::UInt16Type> {
  static constexpr ParquetType::type parquet_enum = ParquetType::INT32;
  static const uint16_t value;
};

const uint16_t test_traits<::arrow::UInt16Type>::value(1024);

template <>
struct test_traits<::arrow::Int16Type> {
  static constexpr ParquetType::type parquet_enum = ParquetType::INT32;
  static const int16_t value;
};

const int16_t test_traits<::arrow::Int16Type>::value(-1024);

template <>
struct test_traits<::arrow::UInt32Type> {
  static constexpr ParquetType::type parquet_enum = ParquetType::INT32;
  static const uint32_t value;
};

const uint32_t test_traits<::arrow::UInt32Type>::value(1024);

template <>
struct test_traits<::arrow::Int32Type> {
  static constexpr ParquetType::type parquet_enum = ParquetType::INT32;
  static const int32_t value;
};

const int32_t test_traits<::arrow::Int32Type>::value(-1024);

template <>
struct test_traits<::arrow::UInt64Type> {
  static constexpr ParquetType::type parquet_enum = ParquetType::INT64;
  static const uint64_t value;
};

const uint64_t test_traits<::arrow::UInt64Type>::value(1024);

template <>
struct test_traits<::arrow::Int64Type> {
  static constexpr ParquetType::type parquet_enum = ParquetType::INT64;
  static const int64_t value;
};

const int64_t test_traits<::arrow::Int64Type>::value(-1024);

template <>
struct test_traits<::arrow::TimestampType> {
  static constexpr ParquetType::type parquet_enum = ParquetType::INT64;
  static const int64_t value;
};

const int64_t test_traits<::arrow::TimestampType>::value(14695634030000);

template <>
struct test_traits<::arrow::Date32Type> {
  static constexpr ParquetType::type parquet_enum = ParquetType::INT32;
  static const int32_t value;
};

const int32_t test_traits<::arrow::Date32Type>::value(170000);

template <>
struct test_traits<::arrow::FloatType> {
  static constexpr ParquetType::type parquet_enum = ParquetType::FLOAT;
  static const float value;
};

const float test_traits<::arrow::FloatType>::value(2.1f);

template <>
struct test_traits<::arrow::DoubleType> {
  static constexpr ParquetType::type parquet_enum = ParquetType::DOUBLE;
  static const double value;
};

const double test_traits<::arrow::DoubleType>::value(4.2);

template <>
struct test_traits<::arrow::StringType> {
  static constexpr ParquetType::type parquet_enum = ParquetType::BYTE_ARRAY;
  static const std::string value;
};

template <>
struct test_traits<::arrow::BinaryType> {
  static constexpr ParquetType::type parquet_enum = ParquetType::BYTE_ARRAY;
  static const std::string value;
};

template <>
struct test_traits<::arrow::FixedSizeBinaryType> {
  static constexpr ParquetType::type parquet_enum = ParquetType::FIXED_LEN_BYTE_ARRAY;
  static const std::string value;
};

const std::string test_traits<::arrow::StringType>::value("Test");            // NOLINT
const std::string test_traits<::arrow::BinaryType>::value({0, 1, 2, 3});      // NOLINT
const std::string test_traits<::arrow::FixedSizeBinaryType>::value("Fixed");  // NOLINT

template <typename T>
using ParquetDataType = PhysicalType<test_traits<T>::parquet_enum>;

template <typename T>
using ParquetWriter = TypedColumnWriter<ParquetDataType<T>>;

Result<std::shared_ptr<Buffer>> WriteTableToBuffer(
    const std::shared_ptr<Table>& table, int64_t row_group_size,
    const std::shared_ptr<WriterProperties>& properties = default_writer_properties(),
    const std::shared_ptr<ArrowWriterProperties>& arrow_properties =
        default_arrow_writer_properties()) {
  auto sink = CreateOutputStream();
  ARROW_RETURN_NOT_OK(WriteTable(*table, ::arrow::default_memory_pool(), sink,
                                 row_group_size, properties, arrow_properties));
  return sink->Finish();
}

void WriteTableToBuffer(const std::shared_ptr<Table>& table, int64_t row_group_size,
                        const std::shared_ptr<ArrowWriterProperties>& arrow_properties,
                        std::shared_ptr<Buffer>* out) {
  auto write_props = WriterProperties::Builder().write_batch_size(100)->build();
  ASSERT_OK_AND_ASSIGN(
      *out, WriteTableToBuffer(table, row_group_size, write_props, arrow_properties));
}

void DoRoundtrip(const std::shared_ptr<Table>& table, int64_t row_group_size,
                 std::shared_ptr<Table>* out,
                 const std::shared_ptr<::parquet::WriterProperties>& writer_properties =
                     ::parquet::default_writer_properties(),
                 const std::shared_ptr<ArrowWriterProperties>& arrow_writer_properties =
                     default_arrow_writer_properties(),
                 const ArrowReaderProperties& arrow_reader_properties =
                     default_arrow_reader_properties()) {
  auto sink = CreateOutputStream();
  ASSERT_OK_NO_THROW(WriteTable(*table, ::arrow::default_memory_pool(), sink,
                                row_group_size, writer_properties,
                                arrow_writer_properties));
  ASSERT_OK_AND_ASSIGN(auto buffer, sink->Finish());

  std::unique_ptr<FileReader> reader;
  FileReaderBuilder builder;
  ASSERT_OK_NO_THROW(builder.Open(std::make_shared<BufferReader>(buffer)));
  ASSERT_OK(builder.properties(arrow_reader_properties)->Build(&reader));
  ASSERT_OK_AND_ASSIGN(*out, reader->ReadTable());
}

void CheckConfiguredRoundtrip(
    const std::shared_ptr<Table>& input_table,
    const std::shared_ptr<Table>& expected_table = nullptr,
    const std::shared_ptr<::parquet::WriterProperties>& writer_properties =
        ::parquet::default_writer_properties(),
    const std::shared_ptr<ArrowWriterProperties>& arrow_writer_properties =
        default_arrow_writer_properties(),
    const ArrowReaderProperties& arrow_reader_properties =
        default_arrow_reader_properties()) {
  std::shared_ptr<Table> actual_table;
  ASSERT_NO_FATAL_FAILURE(DoRoundtrip(input_table, input_table->num_rows(), &actual_table,
                                      writer_properties, arrow_writer_properties,
                                      arrow_reader_properties));
  if (expected_table) {
    ASSERT_NO_FATAL_FAILURE(::arrow::AssertSchemaEqual(*actual_table->schema(),
                                                       *expected_table->schema(),
                                                       /*check_metadata=*/false));
    ASSERT_NO_FATAL_FAILURE(::arrow::AssertTablesEqual(*expected_table, *actual_table));
  } else {
    ASSERT_NO_FATAL_FAILURE(::arrow::AssertSchemaEqual(*actual_table->schema(),
                                                       *input_table->schema(),
                                                       /*check_metadata=*/false));
    ASSERT_NO_FATAL_FAILURE(::arrow::AssertTablesEqual(*input_table, *actual_table));
  }
}

void DoSimpleRoundtrip(const std::shared_ptr<Table>& table, bool use_threads,
                       int64_t row_group_size, const std::vector<int>& column_subset,
                       std::shared_ptr<Table>* out,
                       const std::shared_ptr<ArrowWriterProperties>&
                           arrow_writer_properties = default_arrow_writer_properties(),
                       const ArrowReaderProperties& arrow_reader_properties =
                           default_arrow_reader_properties()) {
  std::shared_ptr<Buffer> buffer;
  ASSERT_NO_FATAL_FAILURE(
      WriteTableToBuffer(table, row_group_size, arrow_writer_properties, &buffer));

  std::unique_ptr<FileReader> reader;
  FileReaderBuilder builder;
  ASSERT_OK_NO_THROW(builder.Open(std::make_shared<BufferReader>(buffer)));
  ASSERT_OK(builder.properties(arrow_reader_properties)->Build(&reader));

  reader->set_use_threads(use_threads);
  if (column_subset.size() > 0) {
    ASSERT_OK_AND_ASSIGN(*out, reader->ReadTable(column_subset));
  } else {
    // Read everything
    ASSERT_OK_AND_ASSIGN(*out, reader->ReadTable());
  }
}

void DoRoundTripWithBatches(
    const std::shared_ptr<Table>& table, bool use_threads, int64_t row_group_size,
    const std::vector<int>& column_subset, std::shared_ptr<Table>* out,
    const std::shared_ptr<ArrowWriterProperties>& arrow_writer_properties =
        default_arrow_writer_properties(),
    ArrowReaderProperties arrow_reader_properties = default_arrow_reader_properties()) {
  std::shared_ptr<Buffer> buffer;
  ASSERT_NO_FATAL_FAILURE(
      WriteTableToBuffer(table, row_group_size, arrow_writer_properties, &buffer));

  std::unique_ptr<FileReader> reader;
  FileReaderBuilder builder;
  ASSERT_OK_NO_THROW(builder.Open(std::make_shared<BufferReader>(buffer)));
  arrow_reader_properties.set_batch_size(row_group_size - 1);
  ASSERT_OK_NO_THROW(builder.memory_pool(::arrow::default_memory_pool())
                         ->properties(arrow_reader_properties)
                         ->Build(&reader));
  std::unique_ptr<::arrow::RecordBatchReader> batch_reader;
  if (column_subset.size() > 0) {
    ASSERT_OK_AND_ASSIGN(
        batch_reader,
        reader->GetRecordBatchReader(
            Iota(reader->parquet_reader()->metadata()->num_row_groups()), column_subset));
  } else {
    // Read everything

    ASSERT_OK_AND_ASSIGN(
        batch_reader, reader->GetRecordBatchReader(
                          Iota(reader->parquet_reader()->metadata()->num_row_groups())));
  }
  ASSERT_OK_AND_ASSIGN(*out, Table::FromRecordBatchReader(batch_reader.get()));
}

void CheckSimpleRoundtrip(const std::shared_ptr<Table>& table, int64_t row_group_size,
                          const std::shared_ptr<ArrowWriterProperties>&
                              arrow_writer_properties = default_arrow_writer_properties(),
                          const ArrowReaderProperties& arrow_reader_properties =
                              default_arrow_reader_properties()) {
  std::shared_ptr<Table> result;
  ASSERT_NO_FATAL_FAILURE(
      DoSimpleRoundtrip(table, false /* use_threads */, row_group_size, {}, &result,
                        arrow_writer_properties, arrow_reader_properties));
  ::arrow::AssertSchemaEqual(*table->schema(), *result->schema(),
                             /*check_metadata=*/false);
  ASSERT_OK(result->ValidateFull());

  ::arrow::AssertTablesEqual(*table, *result, false);

  ASSERT_NO_FATAL_FAILURE(
      DoRoundTripWithBatches(table, false /* use_threads */, row_group_size, {}, &result,
                             arrow_writer_properties, arrow_reader_properties));
  ::arrow::AssertSchemaEqual(*table->schema(), *result->schema(),
                             /*check_metadata=*/false);
  ASSERT_OK(result->ValidateFull());

  ::arrow::AssertTablesEqual(*table, *result, false);
}

static std::shared_ptr<GroupNode> MakeSimpleSchema(const DataType& type,
                                                   Repetition::type repetition) {
  int32_t byte_width = -1;

  switch (type.id()) {
    case ::arrow::Type::DICTIONARY: {
      const auto& dict_type = static_cast<const ::arrow::DictionaryType&>(type);
      const DataType& values_type = *dict_type.value_type();
      switch (values_type.id()) {
        case ::arrow::Type::FIXED_SIZE_BINARY:
          byte_width =
              static_cast<const ::arrow::FixedSizeBinaryType&>(values_type).byte_width();
          break;
        case ::arrow::Type::HALF_FLOAT:
          byte_width = sizeof(::arrow::HalfFloatType::c_type);
          break;
        case ::arrow::Type::DECIMAL128:
        case ::arrow::Type::DECIMAL256: {
          const auto& decimal_type = static_cast<const DecimalType&>(values_type);
          byte_width = DecimalType::DecimalSize(decimal_type.precision());
        } break;
        default:
          break;
      }
    } break;
    case ::arrow::Type::FIXED_SIZE_BINARY:
      byte_width = static_cast<const ::arrow::FixedSizeBinaryType&>(type).byte_width();
      break;
    case ::arrow::Type::HALF_FLOAT:
      byte_width = sizeof(::arrow::HalfFloatType::c_type);
      break;
    case ::arrow::Type::DECIMAL128:
    case ::arrow::Type::DECIMAL256: {
      const auto& decimal_type = static_cast<const DecimalType&>(type);
      byte_width = DecimalType::DecimalSize(decimal_type.precision());
    } break;
    default:
      break;
  }
  auto pnode = PrimitiveNode::Make("column1", repetition, get_logical_type(type),
                                   get_physical_type(type), byte_width);
  NodePtr node_ =
      GroupNode::Make("schema", Repetition::REQUIRED, std::vector<NodePtr>({pnode}));
  return std::static_pointer_cast<GroupNode>(node_);
}

void ReadSingleColumnFileStatistics(std::unique_ptr<FileReader> file_reader,
                                    std::shared_ptr<Scalar>* min,
                                    std::shared_ptr<Scalar>* max) {
  auto metadata = file_reader->parquet_reader()->metadata();
  ASSERT_EQ(1, metadata->num_row_groups());
  ASSERT_EQ(1, metadata->num_columns());

  auto row_group = metadata->RowGroup(0);
  ASSERT_EQ(1, row_group->num_columns());

  auto column = row_group->ColumnChunk(0);
  ASSERT_TRUE(column->is_stats_set());
  auto statistics = column->statistics();

  ASSERT_OK(StatisticsAsScalars(*statistics, min, max));
}

void DownsampleInt96RoundTrip(std::shared_ptr<Array> arrow_vector_in,
                              std::shared_ptr<Array> arrow_vector_out,
                              ::arrow::TimeUnit::type unit) {
  // Create single input table of NS to be written to parquet with INT96
  auto input_schema =
      ::arrow::schema({::arrow::field("f", ::arrow::timestamp(TimeUnit::NANO))});
  auto input = Table::Make(input_schema, {arrow_vector_in});

  // Create an expected schema for each resulting table (one for each "downsampled" ts)
  auto ex_schema = ::arrow::schema({::arrow::field("f", ::arrow::timestamp(unit))});
  auto ex_result = Table::Make(ex_schema, {arrow_vector_out});

  std::shared_ptr<Table> result;

  ArrowReaderProperties arrow_reader_prop;
  arrow_reader_prop.set_coerce_int96_timestamp_unit(unit);

  ASSERT_NO_FATAL_FAILURE(DoRoundtrip(
      input, input->num_rows(), &result, default_writer_properties(),
      ArrowWriterProperties::Builder().enable_deprecated_int96_timestamps()->build(),
      arrow_reader_prop));

  ASSERT_NO_FATAL_FAILURE(::arrow::AssertSchemaEqual(*ex_result->schema(),
                                                     *result->schema(),
                                                     /*check_metadata=*/false));

  ASSERT_NO_FATAL_FAILURE(::arrow::AssertTablesEqual(*ex_result, *result));
}

// Non-template base class for TestParquetIO, to avoid code duplication
class ParquetIOTestBase : public ::testing::Test {
 public:
  virtual void SetUp() {}

  std::unique_ptr<ParquetFileWriter> MakeWriter(
      const std::shared_ptr<GroupNode>& schema) {
    sink_ = CreateOutputStream();
    return ParquetFileWriter::Open(sink_, schema);
  }

  Result<std::unique_ptr<FileReader>> ReaderFromBuffer(
      const std::shared_ptr<Buffer>& buffer,
      const ArrowReaderProperties& properties = default_arrow_reader_properties()) {
    FileReaderBuilder builder;
    std::unique_ptr<FileReader> out;
    RETURN_NOT_OK(builder.Open(std::make_shared<BufferReader>(buffer)));
    RETURN_NOT_OK(builder.memory_pool(::arrow::default_memory_pool())
                      ->properties(properties)
                      ->Build(&out));
    return out;
  }

  Result<std::unique_ptr<FileReader>> ReaderFromSink(
      const ArrowReaderProperties& properties = default_arrow_reader_properties()) {
    ARROW_ASSIGN_OR_RAISE(auto buffer, sink_->Finish());
    return ReaderFromBuffer(buffer, properties);
  }

  void ReaderFromSink(
      std::unique_ptr<FileReader>* out,
      const ArrowReaderProperties& properties = default_arrow_reader_properties()) {
    ASSERT_OK_NO_THROW(ReaderFromSink(properties).Value(out));
  }

  void ReadSingleColumnFile(std::unique_ptr<FileReader> file_reader,
                            std::shared_ptr<Array>* out) {
    std::unique_ptr<ColumnReader> column_reader;
    ASSERT_OK_NO_THROW(file_reader->GetColumn(0, &column_reader));
    ASSERT_NE(nullptr, column_reader.get());

    std::shared_ptr<ChunkedArray> chunked_out;
    ASSERT_OK(column_reader->NextBatch(SMALL_SIZE, &chunked_out));

    ASSERT_EQ(1, chunked_out->num_chunks());
    *out = chunked_out->chunk(0);
    ASSERT_NE(nullptr, out->get());
    ASSERT_OK((*out)->ValidateFull());
  }

  void ReadAndCheckSingleColumnFile(std::unique_ptr<FileReader> file_reader,
                                    const Array& values) {
    std::shared_ptr<Array> out;
    ReadSingleColumnFile(std::move(file_reader), &out);
    AssertArraysEqual(values, *out);
  }

  void ReadAndCheckSingleColumnFile(
      const Array& values,
      const ArrowReaderProperties& properties = default_arrow_reader_properties()) {
    ASSERT_OK_AND_ASSIGN(auto file_reader, ReaderFromSink(properties));
    ReadAndCheckSingleColumnFile(std::move(file_reader), values);
  }

  void ReadTableFromFile(std::unique_ptr<FileReader> reader, bool expect_metadata,
                         std::shared_ptr<Table>* out) {
    ASSERT_OK_AND_ASSIGN(*out, reader->ReadTable());
    auto key_value_metadata =
        reader->parquet_reader()->metadata()->key_value_metadata().get();
    if (!expect_metadata) {
      ASSERT_EQ(nullptr, key_value_metadata);
    } else {
      ASSERT_NE(nullptr, key_value_metadata);
    }
    ASSERT_NE(nullptr, out->get());
  }

  void ReadTableFromFile(std::unique_ptr<FileReader> reader,
                         std::shared_ptr<Table>* out) {
    ReadTableFromFile(std::move(reader), /*expect_metadata=*/false, out);
  }

  void RoundTripSingleColumn(
      const std::shared_ptr<Array>& values, const std::shared_ptr<Array>& expected,
      const std::shared_ptr<::parquet::ArrowWriterProperties>& arrow_properties,
      const ArrowReaderProperties& reader_properties = default_arrow_reader_properties(),
      bool nullable = true) {
    std::shared_ptr<Table> table = MakeSimpleTable(values, nullable);
    this->ResetSink();
    ASSERT_OK_NO_THROW(WriteTable(*table, ::arrow::default_memory_pool(), this->sink_,
                                  values->length(), default_writer_properties(),
                                  arrow_properties));

    std::shared_ptr<Table> out;
    std::unique_ptr<FileReader> reader;
    ASSERT_NO_FATAL_FAILURE(this->ReaderFromSink(&reader, reader_properties));
    const bool expect_metadata = arrow_properties->store_schema();
    ASSERT_NO_FATAL_FAILURE(
        this->ReadTableFromFile(std::move(reader), expect_metadata, &out));
    ASSERT_EQ(1, out->num_columns());
    ASSERT_EQ(table->num_rows(), out->num_rows());

    const auto chunked_array = out->column(0);
    ASSERT_EQ(1, chunked_array->num_chunks());

    AssertArraysEqual(*expected, *chunked_array->chunk(0), /*verbose=*/true);
  }

  // Prepare table of empty lists, with null values array (ARROW-2744)
  void PrepareEmptyListsTable(int64_t size, std::shared_ptr<Table>* out) {
    std::shared_ptr<Array> lists;
    ASSERT_OK(MakeEmptyListsArray(size, &lists));
    *out = MakeSimpleTable(lists, true /* nullable_lists */);
  }

  void ReadAndCheckSingleColumnTable(const std::shared_ptr<Array>& values) {
    std::shared_ptr<::arrow::Table> out;
    std::unique_ptr<FileReader> reader;
    ReaderFromSink(&reader);
    ReadTableFromFile(std::move(reader), &out);
    ASSERT_EQ(1, out->num_columns());
    ASSERT_EQ(values->length(), out->num_rows());

    std::shared_ptr<ChunkedArray> chunked_array = out->column(0);
    ASSERT_EQ(1, chunked_array->num_chunks());
    auto result = chunked_array->chunk(0);

    AssertArraysEqual(*values, *result);
  }

  void CheckRoundTrip(const std::shared_ptr<Table>& table) {
    CheckSimpleRoundtrip(table, table->num_rows());
  }

  template <typename ArrayType>
  void WriteColumn(const std::shared_ptr<GroupNode>& schema,
                   const std::shared_ptr<ArrayType>& values) {
    SchemaDescriptor descriptor;
    ASSERT_NO_THROW(descriptor.Init(schema));
    std::shared_ptr<::arrow::Schema> arrow_schema;
    ArrowReaderProperties props;
    ASSERT_OK_NO_THROW(FromParquetSchema(&descriptor, props, &arrow_schema));

    std::unique_ptr<FileWriter> writer;
    ASSERT_OK_NO_THROW(FileWriter::Make(::arrow::default_memory_pool(),
                                        MakeWriter(schema), arrow_schema,
                                        default_arrow_writer_properties(), &writer));
    ASSERT_OK_NO_THROW(writer->NewRowGroup());
    ASSERT_OK_NO_THROW(writer->WriteColumnChunk(*values));
    ASSERT_OK_NO_THROW(writer->Close());
    // writer->Close() should be idempotent
    ASSERT_OK_NO_THROW(writer->Close());
  }

  void ResetSink() { sink_ = CreateOutputStream(); }

  std::shared_ptr<::arrow::io::BufferOutputStream> sink_;
};

class TestReadDecimals : public ParquetIOTestBase {
 public:
  void CheckReadFromByteArrays(
      const std::shared_ptr<const LogicalType>& logical_type,
      const std::vector<std::vector<uint8_t>>& values, const Array& expected,
      ArrowReaderProperties properties = default_arrow_reader_properties()) {
    std::vector<ByteArray> byte_arrays(values.size());
    std::transform(values.begin(), values.end(), byte_arrays.begin(),
                   [](const std::vector<uint8_t>& bytes) {
                     return ByteArray(static_cast<uint32_t>(bytes.size()), bytes.data());
                   });

    auto node = PrimitiveNode::Make("decimals", Repetition::REQUIRED, logical_type,
                                    Type::BYTE_ARRAY);
    auto schema =
        GroupNode::Make("schema", Repetition::REQUIRED, std::vector<NodePtr>{node});

    auto file_writer = MakeWriter(checked_pointer_cast<GroupNode>(schema));
    auto column_writer = file_writer->AppendRowGroup()->NextColumn();
    auto typed_writer = checked_cast<TypedColumnWriter<ByteArrayType>*>(column_writer);
    typed_writer->WriteBatch(static_cast<int64_t>(byte_arrays.size()),
                             /*def_levels=*/nullptr,
                             /*rep_levels=*/nullptr, byte_arrays.data());
    column_writer->Close();
    file_writer->Close();
    ASSERT_OK_AND_ASSIGN(auto buffer, sink_->Finish());

    // The binary_type setting shouldn't affect the results
    for (auto binary_type : {::arrow::Type::BINARY, ::arrow::Type::LARGE_BINARY,
                             ::arrow::Type::BINARY_VIEW}) {
      properties.set_binary_type(binary_type);
      ASSERT_OK_AND_ASSIGN(auto reader, ReaderFromBuffer(buffer, properties));
      ReadAndCheckSingleColumnFile(std::move(reader), expected);
    }
  }
};

// The Decimal roundtrip tests always go through the FixedLenByteArray path,
// check the ByteArray case manually.

TEST_F(TestReadDecimals, Decimal32ByteArray) {
  const std::vector<std::vector<uint8_t>> big_endian_decimals = {
      // 123456
      {1, 226, 64},
      // 987654
      {15, 18, 6},
      // -123456
      {255, 254, 29, 192},
  };

  ArrowReaderProperties properties = default_arrow_reader_properties();
  properties.set_smallest_decimal_enabled(true);

  auto expected =
      ArrayFromJSON(::arrow::decimal32(6, 3), R"(["123.456", "987.654", "-123.456"])");
  CheckReadFromByteArrays(LogicalType::Decimal(6, 3), big_endian_decimals, *expected,
                          properties);
}

TEST_F(TestReadDecimals, Decimal64ByteArray) {
  const std::vector<std::vector<uint8_t>> big_endian_decimals = {
      // 123456
      {1, 226, 64},
      // 987654
      {15, 18, 6},
      // -123456
      {255, 255, 255, 255, 255, 254, 29, 192},
  };

  ArrowReaderProperties properties = default_arrow_reader_properties();
  properties.set_smallest_decimal_enabled(true);

  auto expected =
      ArrayFromJSON(::arrow::decimal64(16, 3), R"(["123.456", "987.654", "-123.456"])");
  CheckReadFromByteArrays(LogicalType::Decimal(16, 3), big_endian_decimals, *expected,
                          properties);
}

TEST_F(TestReadDecimals, Decimal128ByteArray) {
  const std::vector<std::vector<uint8_t>> big_endian_decimals = {
      // 123456
      {1, 226, 64},
      // 987654
      {15, 18, 6},
      // -123456
      {255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 254, 29, 192},
  };

  auto expected =
      ArrayFromJSON(::arrow::decimal128(6, 3), R"(["123.456", "987.654", "-123.456"])");
  CheckReadFromByteArrays(LogicalType::Decimal(6, 3), big_endian_decimals, *expected);
}

TEST_F(TestReadDecimals, Decimal256ByteArray) {
  const std::vector<std::vector<uint8_t>> big_endian_decimals = {
      // 123456
      {1, 226, 64},
      // 987654
      {15, 18, 6},
      // -123456
      {255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255,
       255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 254, 29,  192},
  };

  auto expected =
      ArrayFromJSON(::arrow::decimal256(40, 3), R"(["123.456", "987.654", "-123.456"])");
  CheckReadFromByteArrays(LogicalType::Decimal(40, 3), big_endian_decimals, *expected);
}

template <typename TestType>
class TestParquetIO : public ParquetIOTestBase {
 public:
  void PrepareListTable(int64_t size, bool nullable_lists, bool nullable_elements,
                        int64_t null_count, std::shared_ptr<Table>* out) {
    std::shared_ptr<Array> values;
    ASSERT_OK(NullableArray<TestType>(size * size, nullable_elements ? null_count : 0,
                                      kDefaultSeed, &values));
    // Also test that slice offsets are respected
    values = values->Slice(5, values->length() - 5);
    std::shared_ptr<ListArray> lists;
    ASSERT_OK(MakeListArray(values, size, nullable_lists ? null_count : 0, "element",
                            nullable_elements, &lists));
    *out = MakeSimpleTable(lists->Slice(3, size - 6), nullable_lists);
  }

  void PrepareListOfListTable(int64_t size, bool nullable_parent_lists,
                              bool nullable_lists, bool nullable_elements,
                              int64_t null_count, std::shared_ptr<Table>* out) {
    std::shared_ptr<Array> values;
    ASSERT_OK(NullableArray<TestType>(size * 6, nullable_elements ? null_count : 0,
                                      kDefaultSeed, &values));
    std::shared_ptr<ListArray> lists;
    ASSERT_OK(MakeListArray(values, size * 3, nullable_lists ? null_count : 0, "item",
                            nullable_elements, &lists));
    std::shared_ptr<ListArray> parent_lists;
    ASSERT_OK(MakeListArray(lists, size, nullable_parent_lists ? null_count : 0, "item",
                            nullable_lists, &parent_lists));
    *out = MakeSimpleTable(parent_lists, nullable_parent_lists);
  }
};

// Below, we only test types which map bijectively to logical Parquet types
// (these tests don't serialize the original Arrow schema in Parquet metadata).
// Other Arrow types are tested elsewhere:
// - UInt32Type is serialized as Parquet INT64 in Parquet 1.0 (but not 2.0)
// - LargeBinaryType and LargeStringType are serialized as Parquet BYTE_ARRAY
//   (and deserialized as BinaryType and StringType, respectively)

typedef ::testing::Types<
    ::arrow::BooleanType, ::arrow::UInt8Type, ::arrow::Int8Type, ::arrow::UInt16Type,
    ::arrow::Int16Type, ::arrow::Int32Type, ::arrow::UInt64Type, ::arrow::Int64Type,
    ::arrow::Date32Type, ::arrow::FloatType, ::arrow::DoubleType, ::arrow::StringType,
    ::arrow::BinaryType, ::arrow::FixedSizeBinaryType, ::arrow::HalfFloatType,
    Decimal128WithPrecisionAndScale<1>, Decimal128WithPrecisionAndScale<5>,
    Decimal128WithPrecisionAndScale<10>, Decimal128WithPrecisionAndScale<19>,
    Decimal128WithPrecisionAndScale<23>, Decimal128WithPrecisionAndScale<27>,
    Decimal128WithPrecisionAndScale<38>, Decimal256WithPrecisionAndScale<39>,
    Decimal256WithPrecisionAndScale<56>, Decimal256WithPrecisionAndScale<76>>
    TestTypes;

TYPED_TEST_SUITE(TestParquetIO, TestTypes);

TYPED_TEST(TestParquetIO, SingleColumnRequiredWrite) {
  std::shared_ptr<Array> values;
  ASSERT_OK(NonNullArray<TypeParam>(SMALL_SIZE, &values));

  std::shared_ptr<GroupNode> schema =
      MakeSimpleSchema(*values->type(), Repetition::REQUIRED);
  ASSERT_NO_FATAL_FAILURE(this->WriteColumn(schema, values));

  ASSERT_NO_FATAL_FAILURE(this->ReadAndCheckSingleColumnFile(*values));
}

TYPED_TEST(TestParquetIO, ZeroChunksTable) {
  auto values = std::make_shared<ChunkedArray>(::arrow::ArrayVector{}, ::arrow::int32());
  auto table = MakeSimpleTable(values, false);

  this->ResetSink();
  ASSERT_OK_NO_THROW(
      WriteTable(*table, ::arrow::default_memory_pool(), this->sink_, SMALL_SIZE));

  std::shared_ptr<Table> out;
  std::unique_ptr<FileReader> reader;
  ASSERT_NO_FATAL_FAILURE(this->ReaderFromSink(&reader));
  ASSERT_NO_FATAL_FAILURE(this->ReadTableFromFile(std::move(reader), &out));
  ASSERT_EQ(1, out->num_columns());
  ASSERT_EQ(0, out->num_rows());
  ASSERT_EQ(0, out->column(0)->length());
  // odd: even though zero chunks were written, a single empty chunk is read
  ASSERT_EQ(1, out->column(0)->num_chunks());
}

TYPED_TEST(TestParquetIO, SingleColumnTableRequiredWrite) {
  std::shared_ptr<Array> values;
  ASSERT_OK(NonNullArray<TypeParam>(SMALL_SIZE, &values));
  std::shared_ptr<Table> table = MakeSimpleTable(values, false);

  this->ResetSink();
  ASSERT_OK_NO_THROW(WriteTable(*table, ::arrow::default_memory_pool(), this->sink_,
                                values->length(), default_writer_properties()));

  std::shared_ptr<Table> out;
  std::unique_ptr<FileReader> reader;
  ASSERT_NO_FATAL_FAILURE(this->ReaderFromSink(&reader));
  ASSERT_NO_FATAL_FAILURE(this->ReadTableFromFile(std::move(reader), &out));
  ASSERT_EQ(1, out->num_columns());
  EXPECT_EQ(table->num_rows(), out->num_rows());

  std::shared_ptr<ChunkedArray> chunked_array = out->column(0);
  ASSERT_EQ(1, chunked_array->num_chunks());

  AssertArraysEqual(*values, *chunked_array->chunk(0));
}

TYPED_TEST(TestParquetIO, SingleColumnOptionalReadWrite) {
  // This also tests max_definition_level = 1
  std::shared_ptr<Array> values;

  ASSERT_OK(NullableArray<TypeParam>(SMALL_SIZE, 10, kDefaultSeed, &values));

  std::shared_ptr<GroupNode> schema =
      MakeSimpleSchema(*values->type(), Repetition::OPTIONAL);
  ASSERT_NO_FATAL_FAILURE(this->WriteColumn(schema, values));

  ASSERT_NO_FATAL_FAILURE(this->ReadAndCheckSingleColumnFile(*values));
}

TYPED_TEST(TestParquetIO, SingleColumnOptionalDictionaryWrite) {
  switch (TypeParam::type_id) {
    case ::arrow::Type::BOOL:
      GTEST_SKIP() << "dictionaries not created for BOOL";
      break;
    case ::arrow::Type::HALF_FLOAT:
      GTEST_SKIP() << "dictionary_encode not supported for HALF_FLOAT";
      break;
    default:
      break;
  }

  std::shared_ptr<Array> values;

  ASSERT_OK(NullableArray<TypeParam>(SMALL_SIZE, 10, kDefaultSeed, &values));

  ASSERT_OK_AND_ASSIGN(Datum out, DictionaryEncode(values));
  std::shared_ptr<Array> dict_values = MakeArray(out.array());
  std::shared_ptr<GroupNode> schema =
      MakeSimpleSchema(*dict_values->type(), Repetition::OPTIONAL);
  ASSERT_NO_FATAL_FAILURE(this->WriteColumn(schema, dict_values));

  ASSERT_NO_FATAL_FAILURE(this->ReadAndCheckSingleColumnFile(*values));
}

TYPED_TEST(TestParquetIO, SingleColumnRequiredSliceWrite) {
  std::shared_ptr<Array> values;
  ASSERT_OK(NonNullArray<TypeParam>(2 * SMALL_SIZE, &values));
  std::shared_ptr<GroupNode> schema =
      MakeSimpleSchema(*values->type(), Repetition::REQUIRED);

  std::shared_ptr<Array> sliced_values = values->Slice(SMALL_SIZE / 2, SMALL_SIZE);
  ASSERT_NO_FATAL_FAILURE(this->WriteColumn(schema, sliced_values));
  ASSERT_NO_FATAL_FAILURE(this->ReadAndCheckSingleColumnFile(*sliced_values));

  // Slice offset 1 higher
  sliced_values = values->Slice(SMALL_SIZE / 2 + 1, SMALL_SIZE);
  ASSERT_NO_FATAL_FAILURE(this->WriteColumn(schema, sliced_values));
  ASSERT_NO_FATAL_FAILURE(this->ReadAndCheckSingleColumnFile(*sliced_values));
}

TYPED_TEST(TestParquetIO, SingleColumnOptionalSliceWrite) {
  std::shared_ptr<Array> values;
  ASSERT_OK(NullableArray<TypeParam>(2 * SMALL_SIZE, SMALL_SIZE, kDefaultSeed, &values));
  std::shared_ptr<GroupNode> schema =
      MakeSimpleSchema(*values->type(), Repetition::OPTIONAL);

  std::shared_ptr<Array> sliced_values = values->Slice(SMALL_SIZE / 2, SMALL_SIZE);
  ASSERT_NO_FATAL_FAILURE(this->WriteColumn(schema, sliced_values));
  ASSERT_NO_FATAL_FAILURE(this->ReadAndCheckSingleColumnFile(*sliced_values));

  // Slice offset 1 higher, thus different null bitmap.
  sliced_values = values->Slice(SMALL_SIZE / 2 + 1, SMALL_SIZE);
  ASSERT_NO_FATAL_FAILURE(this->WriteColumn(schema, sliced_values));
  ASSERT_NO_FATAL_FAILURE(this->ReadAndCheckSingleColumnFile(*sliced_values));
}

TYPED_TEST(TestParquetIO, SingleColumnTableOptionalReadWrite) {
  // This also tests max_definition_level = 1
  std::shared_ptr<Array> values;

  ASSERT_OK(NullableArray<TypeParam>(SMALL_SIZE, 10, kDefaultSeed, &values));
  std::shared_ptr<Table> table = MakeSimpleTable(values, true);
  ASSERT_NO_FATAL_FAILURE(this->CheckRoundTrip(table));
}

TYPED_TEST(TestParquetIO, SingleEmptyListsColumnReadWrite) {
  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(this->PrepareEmptyListsTable(SMALL_SIZE, &table));
  ASSERT_NO_FATAL_FAILURE(this->CheckRoundTrip(table));
}

TYPED_TEST(TestParquetIO, SingleNullableListNullableColumnReadWrite) {
  std::shared_ptr<Table> table;
  this->PrepareListTable(SMALL_SIZE, true, true, 10, &table);
  this->CheckRoundTrip(table);
}

TYPED_TEST(TestParquetIO, SingleRequiredListNullableColumnReadWrite) {
  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(this->PrepareListTable(SMALL_SIZE, false, true, 10, &table));
  ASSERT_NO_FATAL_FAILURE(this->CheckRoundTrip(table));
}

TYPED_TEST(TestParquetIO, SingleNullableListRequiredColumnReadWrite) {
  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(this->PrepareListTable(SMALL_SIZE, true, false, 10, &table));
  ASSERT_NO_FATAL_FAILURE(this->CheckRoundTrip(table));
}

TYPED_TEST(TestParquetIO, SingleRequiredListRequiredColumnReadWrite) {
  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(this->PrepareListTable(SMALL_SIZE, false, false, 0, &table));
  ASSERT_NO_FATAL_FAILURE(this->CheckRoundTrip(table));
}

TYPED_TEST(TestParquetIO, SingleNullableListRequiredListRequiredColumnReadWrite) {
  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(
      this->PrepareListOfListTable(SMALL_SIZE, true, false, false, 0, &table));
  ASSERT_NO_FATAL_FAILURE(this->CheckRoundTrip(table));
}

TYPED_TEST(TestParquetIO, SingleColumnRequiredChunkedWrite) {
  std::shared_ptr<Array> values;
  ASSERT_OK(NonNullArray<TypeParam>(SMALL_SIZE, &values));
  int64_t chunk_size = values->length() / 4;

  std::shared_ptr<GroupNode> schema =
      MakeSimpleSchema(*values->type(), Repetition::REQUIRED);
  SchemaDescriptor descriptor;
  ASSERT_NO_THROW(descriptor.Init(schema));
  std::shared_ptr<::arrow::Schema> arrow_schema;
  ArrowReaderProperties props;
  ASSERT_OK_NO_THROW(FromParquetSchema(&descriptor, props, &arrow_schema));

  std::unique_ptr<FileWriter> writer;
  ASSERT_OK_NO_THROW(FileWriter::Make(::arrow::default_memory_pool(),
                                      this->MakeWriter(schema), arrow_schema,
                                      default_arrow_writer_properties(), &writer));
  for (int i = 0; i < 4; i++) {
    ASSERT_OK_NO_THROW(writer->NewRowGroup());
    std::shared_ptr<Array> sliced_array = values->Slice(i * chunk_size, chunk_size);
    ASSERT_OK_NO_THROW(writer->WriteColumnChunk(*sliced_array));
  }
  ASSERT_OK_NO_THROW(writer->Close());

  ASSERT_NO_FATAL_FAILURE(this->ReadAndCheckSingleColumnFile(*values));
}

TYPED_TEST(TestParquetIO, SingleColumnTableRequiredChunkedWrite) {
  std::shared_ptr<Array> values;
  ASSERT_OK(NonNullArray<TypeParam>(LARGE_SIZE, &values));
  std::shared_ptr<Table> table = MakeSimpleTable(values, false);

  this->ResetSink();
  ASSERT_OK_NO_THROW(WriteTable(*table, default_memory_pool(), this->sink_, 512,
                                default_writer_properties()));

  ASSERT_NO_FATAL_FAILURE(this->ReadAndCheckSingleColumnTable(values));
}

TYPED_TEST(TestParquetIO, SingleColumnTableRequiredChunkedWriteArrowIO) {
  std::shared_ptr<Array> values;
  ASSERT_OK(NonNullArray<TypeParam>(LARGE_SIZE, &values));
  std::shared_ptr<Table> table = MakeSimpleTable(values, false);

  this->ResetSink();
  auto buffer = AllocateBuffer();

  {
    // BufferOutputStream closed on gc
    auto arrow_sink_ = std::make_shared<::arrow::io::BufferOutputStream>(buffer);
    ASSERT_OK_NO_THROW(WriteTable(*table, default_memory_pool(), arrow_sink_, 512,
                                  default_writer_properties()));

    // XXX: Remove this after ARROW-455 completed
    ASSERT_OK(arrow_sink_->Close());
  }

  auto pbuffer = std::make_shared<Buffer>(buffer->data(), buffer->size());

  auto source = std::make_shared<BufferReader>(pbuffer);
  std::shared_ptr<::arrow::Table> out;
  ASSERT_OK_AND_ASSIGN(auto reader, OpenFile(source, ::arrow::default_memory_pool()));
  ASSERT_NO_FATAL_FAILURE(this->ReadTableFromFile(std::move(reader), &out));
  ASSERT_EQ(1, out->num_columns());
  ASSERT_EQ(values->length(), out->num_rows());

  std::shared_ptr<ChunkedArray> chunked_array = out->column(0);
  ASSERT_EQ(1, chunked_array->num_chunks());

  AssertArraysEqual(*values, *chunked_array->chunk(0));
}

TYPED_TEST(TestParquetIO, SingleColumnOptionalChunkedWrite) {
  int64_t chunk_size = SMALL_SIZE / 4;
  std::shared_ptr<Array> values;

  ASSERT_OK(NullableArray<TypeParam>(SMALL_SIZE, 10, kDefaultSeed, &values));

  std::shared_ptr<GroupNode> schema =
      MakeSimpleSchema(*values->type(), Repetition::OPTIONAL);
  SchemaDescriptor descriptor;
  ASSERT_NO_THROW(descriptor.Init(schema));
  std::shared_ptr<::arrow::Schema> arrow_schema;
  ArrowReaderProperties props;
  ASSERT_OK_NO_THROW(FromParquetSchema(&descriptor, props, &arrow_schema));

  std::unique_ptr<FileWriter> writer;
  ASSERT_OK_NO_THROW(FileWriter::Make(::arrow::default_memory_pool(),
                                      this->MakeWriter(schema), arrow_schema,
                                      default_arrow_writer_properties(), &writer));
  for (int i = 0; i < 4; i++) {
    ASSERT_OK_NO_THROW(writer->NewRowGroup());
    std::shared_ptr<Array> sliced_array = values->Slice(i * chunk_size, chunk_size);
    ASSERT_OK_NO_THROW(writer->WriteColumnChunk(*sliced_array));
  }
  ASSERT_OK_NO_THROW(writer->Close());

  ASSERT_NO_FATAL_FAILURE(this->ReadAndCheckSingleColumnFile(*values));
}

TYPED_TEST(TestParquetIO, SingleColumnTableOptionalChunkedWrite) {
  // This also tests max_definition_level = 1
  std::shared_ptr<Array> values;

  ASSERT_OK(NullableArray<TypeParam>(LARGE_SIZE, 100, kDefaultSeed, &values));
  std::shared_ptr<Table> table = MakeSimpleTable(values, true);
  this->ResetSink();
  ASSERT_OK_NO_THROW(WriteTable(*table, ::arrow::default_memory_pool(), this->sink_, 512,
                                default_writer_properties()));

  ASSERT_NO_FATAL_FAILURE(this->ReadAndCheckSingleColumnTable(values));
}

TYPED_TEST(TestParquetIO, FileMetaDataWrite) {
  std::shared_ptr<Array> values;
  ASSERT_OK(NonNullArray<TypeParam>(SMALL_SIZE, &values));
  std::shared_ptr<Table> table = MakeSimpleTable(values, false);
  this->ResetSink();
  ASSERT_OK_NO_THROW(WriteTable(*table, ::arrow::default_memory_pool(), this->sink_,
                                values->length(), default_writer_properties()));

  std::unique_ptr<FileReader> reader;
  ASSERT_NO_FATAL_FAILURE(this->ReaderFromSink(&reader));
  auto metadata = reader->parquet_reader()->metadata();
  ASSERT_EQ(1, metadata->num_columns());
  EXPECT_EQ(table->num_rows(), metadata->num_rows());

  this->ResetSink();

  ASSERT_OK_NO_THROW(::parquet::arrow::WriteFileMetaData(*metadata, this->sink_.get()));

  ASSERT_NO_FATAL_FAILURE(this->ReaderFromSink(&reader));
  auto metadata_written = reader->parquet_reader()->metadata();
  ASSERT_EQ(metadata->size(), metadata_written->size());
  ASSERT_EQ(metadata->num_row_groups(), metadata_written->num_row_groups());
  ASSERT_EQ(metadata->num_rows(), metadata_written->num_rows());
  ASSERT_EQ(metadata->num_columns(), metadata_written->num_columns());
  ASSERT_EQ(metadata->RowGroup(0)->num_rows(), metadata_written->RowGroup(0)->num_rows());
}

TYPED_TEST(TestParquetIO, CheckIterativeColumnRead) {
  // ARROW-5608: Test using ColumnReader with small batch size (1) and non-repeated
  // nullable fields with ASAN.
  std::shared_ptr<Array> values;
  ASSERT_OK(NonNullArray<TypeParam>(SMALL_SIZE, &values));
  std::shared_ptr<Table> table = MakeSimpleTable(values, true);
  this->ResetSink();
  ASSERT_OK_NO_THROW(WriteTable(*table, ::arrow::default_memory_pool(), this->sink_,
                                values->length(), default_writer_properties()));

  std::unique_ptr<FileReader> reader;
  this->ReaderFromSink(&reader);
  std::unique_ptr<ColumnReader> column_reader;
  ASSERT_OK_NO_THROW(reader->GetColumn(0, &column_reader));
  ASSERT_NE(nullptr, column_reader.get());

  // Read one record at a time.
  std::vector<std::shared_ptr<::arrow::Array>> batches;

  for (int64_t i = 0; i < values->length(); ++i) {
    std::shared_ptr<::arrow::ChunkedArray> batch;
    ASSERT_OK_NO_THROW(column_reader->NextBatch(1, &batch));
    ASSERT_EQ(1, batch->length());
    ASSERT_EQ(1, batch->num_chunks());
    batches.push_back(batch->chunk(0));
  }

  auto chunked = std::make_shared<::arrow::ChunkedArray>(batches);
  auto chunked_table = ::arrow::Table::Make(table->schema(), {chunked});
  ASSERT_TRUE(table->Equals(*chunked_table));
}

using TestInt96ParquetIO = TestParquetIO<::arrow::TimestampType>;

TEST_F(TestInt96ParquetIO, ReadIntoTimestamp) {
  // This test explicitly tests the conversion from an Impala-style timestamp
  // to a nanoseconds-since-epoch one.

  // 2nd January 1970, 11:35min 145738543ns
  Int96 day;
  day.value[2] = UINT32_C(2440589);
  int64_t seconds = (11 * 60 + 35) * 60;
  Int96SetNanoSeconds(
      day, seconds * INT64_C(1000) * INT64_C(1000) * INT64_C(1000) + 145738543);
  // Compute the corresponding nanosecond timestamp
  struct tm datetime;
  memset(&datetime, 0, sizeof(struct tm));
  datetime.tm_year = 70;
  datetime.tm_mon = 0;
  datetime.tm_mday = 2;
  datetime.tm_hour = 11;
  datetime.tm_min = 35;
  struct tm epoch;
  memset(&epoch, 0, sizeof(struct tm));

  epoch.tm_year = 70;
  epoch.tm_mday = 1;
  // Nanoseconds since the epoch
  int64_t val = lrint(difftime(mktime(&datetime), mktime(&epoch))) * INT64_C(1000000000);
  val += 145738543;

  std::vector<std::shared_ptr<schema::Node>> fields(
      {schema::PrimitiveNode::Make("int96", Repetition::REQUIRED, ParquetType::INT96)});
  std::shared_ptr<schema::GroupNode> schema = std::static_pointer_cast<GroupNode>(
      schema::GroupNode::Make("schema", Repetition::REQUIRED, fields));

  // We cannot write this column with Arrow, so we have to use the plain parquet-cpp API
  // to write an Int96 file.
  this->ResetSink();
  auto writer = ParquetFileWriter::Open(this->sink_, schema);
  RowGroupWriter* rg_writer = writer->AppendRowGroup();
  ColumnWriter* c_writer = rg_writer->NextColumn();
  auto typed_writer = dynamic_cast<TypedColumnWriter<Int96Type>*>(c_writer);
  ASSERT_NE(typed_writer, nullptr);
  typed_writer->WriteBatch(1, nullptr, nullptr, &day);
  c_writer->Close();
  rg_writer->Close();
  writer->Close();

  ::arrow::TimestampBuilder builder(::arrow::timestamp(TimeUnit::NANO),
                                    ::arrow::default_memory_pool());
  ASSERT_OK(builder.Append(val));
  std::shared_ptr<Array> values;
  ASSERT_OK(builder.Finish(&values));
  ASSERT_NO_FATAL_FAILURE(this->ReadAndCheckSingleColumnFile(*values));
}

using TestUInt32ParquetIO = TestParquetIO<::arrow::UInt32Type>;

TEST_F(TestUInt32ParquetIO, Parquet_2_6_Compatibility) {
  // This also tests max_definition_level = 1
  std::shared_ptr<Array> values;

  ASSERT_OK(NullableArray<::arrow::UInt32Type>(LARGE_SIZE, 100, kDefaultSeed, &values));
  std::shared_ptr<Table> table = MakeSimpleTable(values, true);

  // Parquet 2.6 roundtrip should yield an uint32_t column again
  this->ResetSink();
  std::shared_ptr<::parquet::WriterProperties> properties =
      ::parquet::WriterProperties::Builder()
          .version(ParquetVersion::PARQUET_2_6)
          ->build();
  ASSERT_OK_NO_THROW(
      WriteTable(*table, default_memory_pool(), this->sink_, 512, properties));
  ASSERT_NO_FATAL_FAILURE(this->ReadAndCheckSingleColumnTable(values));
}

using TestDurationParquetIO = TestParquetIO<::arrow::DurationType>;

TEST_F(TestDurationParquetIO, Roundtrip) {
  std::vector<bool> is_valid = {true, true, false, true};
  std::vector<int64_t> values = {1, 2, 3, 4};

  std::shared_ptr<Array> int_array, duration_arr;
  ::arrow::ArrayFromVector<::arrow::Int64Type, int64_t>(::arrow::int64(), is_valid,
                                                        values, &int_array);
  ::arrow::ArrayFromVector<::arrow::DurationType, int64_t>(
      ::arrow::duration(TimeUnit::NANO), is_valid, values, &duration_arr);

  // When the original Arrow schema isn't stored, a Duration array comes
  // back as int64 (how it is stored in Parquet)
  this->RoundTripSingleColumn(duration_arr, int_array, default_arrow_writer_properties());

  // When the original Arrow schema is stored, the Duration array type is preserved
  const auto arrow_properties =
      ::parquet::ArrowWriterProperties::Builder().store_schema()->build();
  this->RoundTripSingleColumn(duration_arr, duration_arr, arrow_properties);
}

TEST_F(TestUInt32ParquetIO, Parquet_1_0_Compatibility) {
  // This also tests max_definition_level = 1
  std::shared_ptr<Array> arr;
  ASSERT_OK(NullableArray<::arrow::UInt32Type>(LARGE_SIZE, 100, kDefaultSeed, &arr));

  std::shared_ptr<::arrow::UInt32Array> values =
      std::dynamic_pointer_cast<::arrow::UInt32Array>(arr);

  std::shared_ptr<Table> table = MakeSimpleTable(values, true);

  // Parquet 1.0 returns an int64_t column as there is no way to tell a Parquet 1.0
  // reader that a column is unsigned.
  this->ResetSink();
  std::shared_ptr<::parquet::WriterProperties> properties =
      ::parquet::WriterProperties::Builder()
          .version(ParquetVersion::PARQUET_1_0)
          ->build();
  ASSERT_OK_NO_THROW(
      WriteTable(*table, ::arrow::default_memory_pool(), this->sink_, 512, properties));

  std::shared_ptr<ResizableBuffer> int64_data = AllocateBuffer();
  {
    ASSERT_OK(int64_data->Resize(sizeof(int64_t) * values->length()));
    auto int64_data_ptr = reinterpret_cast<int64_t*>(int64_data->mutable_data());
    auto uint32_data_ptr = reinterpret_cast<const uint32_t*>(values->values()->data());
    const auto cast_uint32_to_int64 = [](uint32_t value) {
      return static_cast<int64_t>(value);
    };
    std::transform(uint32_data_ptr, uint32_data_ptr + values->length(), int64_data_ptr,
                   cast_uint32_to_int64);
  }

  std::vector<std::shared_ptr<Buffer>> buffers{values->null_bitmap(), int64_data};
  auto arr_data = std::make_shared<ArrayData>(::arrow::int64(), values->length(), buffers,
                                              values->null_count());
  std::shared_ptr<Array> expected_values = MakeArray(arr_data);
  ASSERT_NE(expected_values, NULLPTR);

  const auto& expected = static_cast<const ::arrow::Int64Array&>(*expected_values);
  ASSERT_GT(values->length(), 0);
  ASSERT_EQ(values->length(), expected.length());

  // TODO(phillipc): Is there a better way to compare these two arrays?
  // AssertArraysEqual requires the same type, but we only care about values in this case
  for (int i = 0; i < expected.length(); ++i) {
    const bool value_is_valid = values->IsValid(i);
    const bool expected_value_is_valid = expected.IsValid(i);

    ASSERT_EQ(expected_value_is_valid, value_is_valid);

    if (value_is_valid) {
      uint32_t value = values->Value(i);
      int64_t expected_value = expected.Value(i);
      ASSERT_EQ(expected_value, static_cast<int64_t>(value));
    }
  }
}

using TestStringParquetIO = TestParquetIO<::arrow::StringType>;

TEST_F(TestStringParquetIO, EmptyStringColumnRequiredWrite) {
  std::shared_ptr<Array> values;
  ::arrow::StringBuilder builder;
  for (size_t i = 0; i < SMALL_SIZE; i++) {
    ASSERT_OK(builder.Append(""));
  }
  ASSERT_OK(builder.Finish(&values));
  std::shared_ptr<Table> table = MakeSimpleTable(values, false);
  this->ResetSink();
  ASSERT_OK_NO_THROW(WriteTable(*table, ::arrow::default_memory_pool(), this->sink_,
                                values->length(), default_writer_properties()));

  std::shared_ptr<Table> out;
  std::unique_ptr<FileReader> reader;
  ASSERT_NO_FATAL_FAILURE(this->ReaderFromSink(&reader));
  ASSERT_NO_FATAL_FAILURE(this->ReadTableFromFile(std::move(reader), &out));
  ASSERT_EQ(1, out->num_columns());
  ASSERT_EQ(table->num_rows(), out->num_rows());

  std::shared_ptr<ChunkedArray> chunked_array = out->column(0);
  ASSERT_EQ(1, chunked_array->num_chunks());

  AssertArraysEqual(*values, *chunked_array->chunk(0));
}

class TestBinaryLikeParquetIO : public ParquetIOTestBase {
 public:
  void CheckRoundTrip(std::string_view json, ::arrow::Type::type binary_type,
                      const std::shared_ptr<DataType>& specific_type,
                      const std::shared_ptr<DataType>& fallback_type) {
    const auto specific_array = ::arrow::ArrayFromJSON(specific_type, json);
    const auto fallback_array = ::arrow::ArrayFromJSON(fallback_type, json);
    CheckRoundTrip(specific_array, fallback_array, binary_type);
  }

  void CheckRoundTrip(const std::shared_ptr<Array>& specific_array,
                      const std::shared_ptr<Array>& fallback_array,
                      ::arrow::Type::type binary_type) {
    // When the original Arrow schema isn't stored, the array is decoded as
    // the fallback type (since there is no specific Parquet logical
    // type for it).
    this->RoundTripSingleColumn(specific_array, /*expected=*/fallback_array,
                                default_arrow_writer_properties());

    // When the original Arrow schema isn't stored and a binary_type is set,
    // the array is decoded as the specific type.
    ArrowReaderProperties reader_properties;
    reader_properties.set_binary_type(binary_type);
    this->RoundTripSingleColumn(specific_array, /*expected=*/specific_array,
                                default_arrow_writer_properties(), reader_properties);
    this->RoundTripSingleColumn(fallback_array, /*expected=*/specific_array,
                                default_arrow_writer_properties(), reader_properties);

    // When the original Arrow schema is stored, the array is decoded as the
    // specific type.
    const auto writer_properties =
        ArrowWriterProperties::Builder().store_schema()->build();
    this->RoundTripSingleColumn(specific_array, /*expected=*/specific_array,
                                writer_properties);
  }
};

TEST_F(TestBinaryLikeParquetIO, LargeBinary) {
  const std::vector<bool> is_valid = {true, true, false, true};
  const std::vector<std::string> values = {"foo", "", "", "\xff"};
  std::shared_ptr<Array> specific_array;
  ::arrow::ArrayFromVector<::arrow::LargeBinaryType, std::string>(is_valid, values,
                                                                  &specific_array);
  std::shared_ptr<Array> fallback_array;
  ::arrow::ArrayFromVector<::arrow::BinaryType, std::string>(is_valid, values,
                                                             &fallback_array);
  CheckRoundTrip(specific_array, fallback_array, ::arrow::Type::LARGE_BINARY);
}

TEST_F(TestBinaryLikeParquetIO, BinaryView) {
  const std::vector<bool> is_valid = {true, true, false, true};
  const std::vector<std::string> values = {"foo", "", "", "\xff"};
  std::shared_ptr<Array> specific_array;
  ::arrow::ArrayFromVector<::arrow::BinaryViewType, std::string>(is_valid, values,
                                                                 &specific_array);
  std::shared_ptr<Array> fallback_array;
  ::arrow::ArrayFromVector<::arrow::BinaryType, std::string>(is_valid, values,
                                                             &fallback_array);
  CheckRoundTrip(specific_array, fallback_array, ::arrow::Type::BINARY_VIEW);
}

TEST_F(TestBinaryLikeParquetIO, LargeString) {
  CheckRoundTrip(R"(["foo", "", null, "bar"])", ::arrow::Type::LARGE_BINARY,
                 ::arrow::large_utf8(), ::arrow::utf8());
}

TEST_F(TestBinaryLikeParquetIO, StringView) {
  CheckRoundTrip(R"(["foo", "", null, "bar"])", ::arrow::Type::BINARY_VIEW,
                 ::arrow::utf8_view(), ::arrow::utf8());
}

using TestJsonParquetIO = TestParquetIO<::arrow::extension::JsonExtensionType>;

TEST_F(TestJsonParquetIO, JsonExtension) {
  const char* json = R"([
    "null",
    "1234",
    "3.14159",
    "true",
    "false",
    "\"a json string\"",
    "[\"a\", \"json\", \"array\"]",
    "{\"obj\": \"a simple json object\"}"
  ])";

  const auto json_type = ::arrow::extension::json();
  const auto string_array = ::arrow::ArrayFromJSON(::arrow::utf8(), json);
  const auto json_array = ::arrow::ExtensionType::WrapArray(json_type, string_array);

  const auto json_large_type = ::arrow::extension::json(::arrow::large_utf8());
  const auto large_string_array = ::arrow::ArrayFromJSON(::arrow::large_utf8(), json);
  const auto json_large_array =
      ::arrow::ExtensionType::WrapArray(json_large_type, large_string_array);

  // When the original Arrow schema isn't stored and Arrow extensions are disabled,
  // LogicalType::JSON is read as utf8.
  this->RoundTripSingleColumn(json_array, string_array,
                              default_arrow_writer_properties());
  this->RoundTripSingleColumn(json_large_array, string_array,
                              default_arrow_writer_properties());

  // When the original Arrow schema isn't stored and Arrow extensions are enabled,
  // LogicalType::JSON is read as JsonExtensionType with utf8 storage.
  ::parquet::ArrowReaderProperties reader_properties;
  reader_properties.set_arrow_extensions_enabled(true);
  this->RoundTripSingleColumn(json_array, json_array, default_arrow_writer_properties(),
                              reader_properties);
  this->RoundTripSingleColumn(json_large_array, json_array,
                              default_arrow_writer_properties(), reader_properties);

  // When the original Arrow schema is stored, the stored Arrow type is respected.
  const auto writer_properties =
      ::parquet::ArrowWriterProperties::Builder().store_schema()->build();
  this->RoundTripSingleColumn(json_array, json_array, writer_properties);
  this->RoundTripSingleColumn(json_large_array, json_large_array, writer_properties);
}

using TestGeoArrowParquetIO = TestParquetIO<test::GeoArrowWkbExtensionType>;

TEST_F(TestGeoArrowParquetIO, GeoArrowExtension) {
  ::arrow::ExtensionTypeGuard guard(test::geoarrow_wkb());

  // Build a binary WKB array with at least one null value
  ::arrow::BinaryBuilder builder;

  for (int k = 0; k < 10; k++) {
    std::string item = test::MakeWKBPoint(
        {static_cast<double>(k), static_cast<double>(k + 1)}, false, false);
    ASSERT_OK(builder.Append(item));
  }
  ASSERT_OK(builder.AppendNull());
  for (int k = 0; k < 5; k++) {
    std::string item = test::MakeWKBPoint(
        {static_cast<double>(k), static_cast<double>(k + 1)}, false, false);
    ASSERT_OK(builder.Append(item));
  }

  ASSERT_OK_AND_ASSIGN(const auto binary_array, builder.Finish());
  const auto wkb_type = test::geoarrow_wkb_lonlat();
  const auto wkb_array = ::arrow::ExtensionType::WrapArray(wkb_type, binary_array);

  const auto large_wkb_type = test::geoarrow_wkb_lonlat(::arrow::large_binary());
  ASSERT_OK_AND_ASSIGN(const auto large_binary_array,
                       ::arrow::compute::Cast(binary_array, ::arrow::large_binary()));
  const auto large_wkb_array =
      ::arrow::ExtensionType::WrapArray(large_wkb_type, large_binary_array.make_array());

  // When the original Arrow schema isn't stored and Arrow extensions are disabled,
  // LogicalType::GEOMETRY is read as utf8.
  auto writer_properties = default_arrow_writer_properties();
  ASSERT_NO_FATAL_FAILURE(
      this->RoundTripSingleColumn(wkb_array, binary_array, writer_properties));
  ASSERT_NO_FATAL_FAILURE(
      this->RoundTripSingleColumn(large_wkb_array, binary_array, writer_properties));

  // When the original Arrow schema isn't stored and Arrow extensions are enabled,
  // LogicalType::GEOMETRY is read as geoarrow.wkb with binary storage.
  ::parquet::ArrowReaderProperties reader_properties;
  reader_properties.set_arrow_extensions_enabled(true);
  ASSERT_NO_FATAL_FAILURE(this->RoundTripSingleColumn(
      wkb_array, wkb_array, writer_properties, reader_properties));
  ASSERT_NO_FATAL_FAILURE(this->RoundTripSingleColumn(
      large_wkb_array, wkb_array, writer_properties, reader_properties));

  // When the original Arrow schema is stored, the stored Arrow type is respected.
  writer_properties = ::parquet::ArrowWriterProperties::Builder().store_schema()->build();
  ASSERT_NO_FATAL_FAILURE(
      this->RoundTripSingleColumn(wkb_array, wkb_array, writer_properties));
  ASSERT_NO_FATAL_FAILURE(
      this->RoundTripSingleColumn(large_wkb_array, large_wkb_array, writer_properties));
}

using TestFileParquetIO = TestParquetIO<FileExtensionType>;

TEST_F(TestFileParquetIO, FileExtension) {
  const auto storage = ::arrow::struct_({::arrow::field("uri", ::arrow::utf8()),
                                         ::arrow::field("inline", ::arrow::binary())});
  const auto reordered =
      ::arrow::struct_({::arrow::field("inline", ::arrow::large_binary()),
                        ::arrow::field("uri", ::arrow::utf8_view())});
  auto writer_props = ArrowWriterProperties::Builder().store_schema()->build();
  ArrowReaderProperties reader_props;
  reader_props.set_arrow_extensions_enabled(true);

  for (const auto& storage_type : {storage, reordered}) {
    SCOPED_TRACE(storage_type->ToString());
    ASSERT_OK_AND_ASSIGN(auto file_type, FileExtensionType::Make(storage_type));
    auto storage_array =
        ArrayFromJSON(storage_type, R"([{"uri":"u"},{"inline":"x"},null])");
    auto file_array = ::arrow::ExtensionType::WrapArray(file_type, storage_array);
    ASSERT_OK(file_array->ValidateFull());
    auto input = MakeSimpleTable(file_array, /*nullable=*/true);
    ASSERT_OK_AND_ASSIGN(auto buffer,
                         WriteTableToBuffer(input, input->num_rows(),
                                            default_writer_properties(), writer_props));

    ::arrow::ExtensionTypeGuard guard(file_type);
    ASSERT_OK_AND_ASSIGN(auto reader, ReaderFromBuffer(buffer, reader_props));
    ASSERT_OK_AND_ASSIGN(auto full, reader->ReadTable());
    ::arrow::AssertTypeEqual(file_type, full->schema()->field(0)->type());
    ASSERT_TRUE(full->Equals(*input));

    const auto& values = checked_cast<const ::arrow::StructArray&>(*storage_array);
    const int uri_index = values.struct_type()->GetFieldIndex("uri");
    ASSERT_GE(uri_index, 0);
    ASSERT_OK_AND_ASSIGN(auto partial, reader->ReadTable(std::vector<int>{uri_index}));
    ASSERT_EQ(partial->schema()->field(0)->type()->id(), ::arrow::Type::STRUCT);
    ASSERT_EQ(partial->schema()->field(0)->type()->num_fields(), 1);
    ASSERT_EQ(partial->schema()->field(0)->type()->field(0)->name(), "uri");
    ASSERT_OK_AND_ASSIGN(
        auto expected_partial,
        ::arrow::StructArray::Make({values.field(uri_index)}, {"uri"},
                                   values.null_bitmap(), values.null_count()));
    ASSERT_OK(expected_partial->ValidateFull());
    ASSERT_TRUE(
        partial->column(0)->Equals(std::make_shared<ChunkedArray>(expected_partial)));
  }
}

TEST_F(TestFileParquetIO, FileReferenceRoundtrip) {
  auto storage = ::arrow::struct_({::arrow::field("uri", ::arrow::utf8())});
  ASSERT_OK_AND_ASSIGN(auto file_type, FileExtensionType::Make(storage));
  ::arrow::ExtensionTypeGuard guard(file_type);
  ArrowReaderProperties props;
  props.set_arrow_extensions_enabled(true);

  for (const char* filename :
       {"file_reference.parquet", "file_reference_shapes.parquet"}) {
    SCOPED_TRACE(filename);
    FileReaderBuilder builder;
    ASSERT_OK(builder.OpenFile(test::get_data_file(filename)));
    ASSERT_OK_AND_ASSIGN(auto reader, builder.properties(props)->Build());
    ASSERT_OK_AND_ASSIGN(auto table, reader->ReadTable());
    ASSERT_OK(table->ValidateFull());

    // Except for the id column, each column holds FILEs directly or in a list or map.
    for (int i = 1; i < table->num_columns(); ++i) {
      auto type = table->field(i)->type();
      if (type->id() == ArrowId::LIST) {
        type = checked_cast<const ::arrow::ListType&>(*type).value_type();
      } else if (type->id() == ArrowId::MAP) {
        type = checked_cast<const ::arrow::MapType&>(*type).item_type();
      }
      ASSERT_NE(std::dynamic_pointer_cast<FileExtensionType>(type), nullptr)
          << table->field(i)->ToString();
    }

    if (std::string_view(filename) == "file_reference.parquet") {
      ASSERT_EQ(table->num_rows(), 15);
      ASSERT_OK_AND_ASSIGN(auto batch, table->CombineChunksToBatch());
      const auto& files = checked_cast<const FileArray&>(*batch->GetColumnByName("file"));
      const auto& values = checked_cast<const ::arrow::StructArray&>(*files.storage());
      ASSERT_OK_AND_ASSIGN(auto offset, values.GetFieldByName("offset")->GetScalar(4));
      ASSERT_OK_AND_ASSIGN(auto size, values.GetFieldByName("size")->GetScalar(4));
      ASSERT_OK_AND_ASSIGN(auto bytes, values.GetFieldByName("inline")->GetScalar(1));
      ::arrow::AssertScalarsEqual(::arrow::Int64Scalar(4096), *offset);
      ::arrow::AssertScalarsEqual(::arrow::Int64Scalar(51200), *size);
      ::arrow::AssertScalarsEqual(::arrow::BinaryScalar(""), *bytes);
      ASSERT_TRUE(files.IsNull(13));
    }

    ASSERT_NO_FATAL_FAILURE(CheckConfiguredRoundtrip(
        table, /*expected_table=*/nullptr, default_writer_properties(),
        default_arrow_writer_properties(), props));
  }
}

using TestNullParquetIO = TestParquetIO<::arrow::NullType>;

TEST_F(TestNullParquetIO, NullColumn) {
  for (int32_t num_rows : {0, SMALL_SIZE}) {
    std::shared_ptr<Array> values = std::make_shared<::arrow::NullArray>(num_rows);
    std::shared_ptr<Table> table = MakeSimpleTable(values, true /* nullable */);
    this->ResetSink();

    const int64_t chunk_size = std::max(static_cast<int64_t>(1), table->num_rows());
    ASSERT_OK_NO_THROW(WriteTable(*table, ::arrow::default_memory_pool(), this->sink_,
                                  chunk_size, default_writer_properties()));

    std::shared_ptr<Table> out;
    std::unique_ptr<FileReader> reader;
    ASSERT_NO_FATAL_FAILURE(this->ReaderFromSink(&reader));
    ASSERT_NO_FATAL_FAILURE(this->ReadTableFromFile(std::move(reader), &out));
    ASSERT_EQ(1, out->num_columns());
    ASSERT_EQ(num_rows, out->num_rows());

    std::shared_ptr<ChunkedArray> chunked_array = out->column(0);
    ASSERT_EQ(1, chunked_array->num_chunks());
    AssertArraysEqual(*values, *chunked_array->chunk(0));
  }
}

TEST_F(TestNullParquetIO, NullListColumn) {
  std::vector<int32_t> offsets1 = {0};
  std::vector<int32_t> offsets2 = {0, 2, 2, 3, 115};
  for (std::vector<int32_t> offsets : {offsets1, offsets2}) {
    std::shared_ptr<Array> offsets_array, values_array, list_array;
    ::arrow::ArrayFromVector<::arrow::Int32Type, int32_t>(offsets, &offsets_array);
    values_array = std::make_shared<::arrow::NullArray>(offsets.back());
    ASSERT_OK_AND_ASSIGN(list_array,
                         ::arrow::ListArray::FromArrays(*offsets_array, *values_array));

    std::shared_ptr<Table> table = MakeSimpleTable(list_array, false /* nullable */);
    this->ResetSink();

    const int64_t chunk_size = std::max(static_cast<int64_t>(1), table->num_rows());
    ASSERT_OK_NO_THROW(WriteTable(*table, ::arrow::default_memory_pool(), this->sink_,
                                  chunk_size, default_writer_properties()));

    std::shared_ptr<Table> out;
    std::unique_ptr<FileReader> reader;
    this->ReaderFromSink(&reader);
    this->ReadTableFromFile(std::move(reader), &out);
    ASSERT_EQ(1, out->num_columns());
    ASSERT_EQ(offsets.size() - 1, out->num_rows());

    std::shared_ptr<ChunkedArray> chunked_array = out->column(0);
    ASSERT_EQ(1, chunked_array->num_chunks());
    AssertArraysEqual(*list_array, *chunked_array->chunk(0));
  }
}

TEST_F(TestNullParquetIO, NullDictionaryColumn) {
  ASSERT_OK_AND_ASSIGN(auto null_bitmap, ::arrow::AllocateEmptyBitmap(SMALL_SIZE));

  ASSERT_OK_AND_ASSIGN(auto indices, MakeArrayOfNull(::arrow::int8(), SMALL_SIZE));
  std::shared_ptr<::arrow::DictionaryType> dict_type =
      std::make_shared<::arrow::DictionaryType>(::arrow::int8(), ::arrow::null());

  std::shared_ptr<Array> dict = std::make_shared<::arrow::NullArray>(0);
  std::shared_ptr<Array> dict_values =
      std::make_shared<::arrow::DictionaryArray>(dict_type, indices, dict);
  std::shared_ptr<Table> table = MakeSimpleTable(dict_values, true);
  this->ResetSink();
  ASSERT_OK_NO_THROW(WriteTable(*table, ::arrow::default_memory_pool(), this->sink_,
                                dict_values->length(), default_writer_properties()));

  std::shared_ptr<Table> out;
  std::unique_ptr<FileReader> reader;
  ASSERT_NO_FATAL_FAILURE(this->ReaderFromSink(&reader));
  ASSERT_NO_FATAL_FAILURE(this->ReadTableFromFile(std::move(reader), &out));
  ASSERT_EQ(1, out->num_columns());
  ASSERT_EQ(100, out->num_rows());

  std::shared_ptr<ChunkedArray> chunked_array = out->column(0);
  ASSERT_EQ(1, chunked_array->num_chunks());

  std::shared_ptr<Array> expected_values =
      std::make_shared<::arrow::NullArray>(SMALL_SIZE);
  AssertArraysEqual(*expected_values, *chunked_array->chunk(0));
}

template <typename T>
using ParquetCDataType = typename ParquetDataType<T>::c_type;

template <typename T>
struct c_type_trait {
  using ArrowCType = typename T::c_type;
};

template <>
struct c_type_trait<::arrow::BooleanType> {
  using ArrowCType = uint8_t;
};

template <typename TestType>
class TestPrimitiveParquetIO : public TestParquetIO<TestType> {
 public:
  typedef typename c_type_trait<TestType>::ArrowCType T;

  void MakeTestFile(std::vector<T>& values, int num_chunks,
                    std::unique_ptr<FileReader>* reader) {
    TestType dummy;

    std::shared_ptr<GroupNode> schema = MakeSimpleSchema(dummy, Repetition::REQUIRED);
    std::unique_ptr<ParquetFileWriter> file_writer = this->MakeWriter(schema);
    size_t chunk_size = values.size() / num_chunks;
    // Convert to Parquet's expected physical type
    std::vector<uint8_t> values_buffer(sizeof(ParquetCDataType<TestType>) *
                                       values.size());
    auto values_parquet =
        reinterpret_cast<ParquetCDataType<TestType>*>(values_buffer.data());
    std::copy(values.cbegin(), values.cend(), values_parquet);
    for (int i = 0; i < num_chunks; i++) {
      auto row_group_writer = file_writer->AppendRowGroup();
      auto column_writer =
          static_cast<ParquetWriter<TestType>*>(row_group_writer->NextColumn());
      ParquetCDataType<TestType>* data = values_parquet + i * chunk_size;
      column_writer->WriteBatch(chunk_size, nullptr, nullptr, data);
      column_writer->Close();
      row_group_writer->Close();
    }
    file_writer->Close();
    this->ReaderFromSink(reader);
  }

  void CheckSingleColumnRequiredTableRead(int num_chunks) {
    std::vector<T> values(SMALL_SIZE, test_traits<TestType>::value);
    std::unique_ptr<FileReader> file_reader;
    ASSERT_NO_FATAL_FAILURE(MakeTestFile(values, num_chunks, &file_reader));

    std::shared_ptr<Table> out;
    this->ReadTableFromFile(std::move(file_reader), &out);
    ASSERT_EQ(1, out->num_columns());
    ASSERT_EQ(SMALL_SIZE, out->num_rows());

    std::shared_ptr<ChunkedArray> chunked_array = out->column(0);
    ASSERT_EQ(1, chunked_array->num_chunks());
    ExpectArrayT<TestType>(values.data(), chunked_array->chunk(0).get());
  }

  void CheckSingleColumnRequiredRead(int num_chunks) {
    std::vector<T> values(SMALL_SIZE, test_traits<TestType>::value);
    std::unique_ptr<FileReader> file_reader;
    ASSERT_NO_FATAL_FAILURE(MakeTestFile(values, num_chunks, &file_reader));

    std::shared_ptr<Array> out;
    this->ReadSingleColumnFile(std::move(file_reader), &out);

    ExpectArrayT<TestType>(values.data(), out.get());
  }

  void CheckSingleColumnStatisticsRequiredRead() {
    std::vector<T> values(SMALL_SIZE, test_traits<TestType>::value);
    std::unique_ptr<FileReader> file_reader;
    ASSERT_NO_FATAL_FAILURE(MakeTestFile(values, 1, &file_reader));

    std::shared_ptr<Scalar> min, max;
    ReadSingleColumnFileStatistics(std::move(file_reader), &min, &max);

    ASSERT_OK_AND_ASSIGN(
        auto value, ::arrow::MakeScalar(::arrow::TypeTraits<TestType>::type_singleton(),
                                        test_traits<TestType>::value));

    ASSERT_TRUE(value->Equals(*min));
    ASSERT_TRUE(value->Equals(*max));
  }
};

typedef ::testing::Types<::arrow::BooleanType, ::arrow::UInt8Type, ::arrow::Int8Type,
                         ::arrow::UInt16Type, ::arrow::Int16Type, ::arrow::UInt32Type,
                         ::arrow::Int32Type, ::arrow::UInt64Type, ::arrow::Int64Type,
                         ::arrow::FloatType, ::arrow::DoubleType>
    PrimitiveTestTypes;

TYPED_TEST_SUITE(TestPrimitiveParquetIO, PrimitiveTestTypes);

TYPED_TEST(TestPrimitiveParquetIO, SingleColumnRequiredRead) {
  ASSERT_NO_FATAL_FAILURE(this->CheckSingleColumnRequiredRead(1));
}

TYPED_TEST(TestPrimitiveParquetIO, SingleColumnStatisticsRequiredRead) {
  ASSERT_NO_FATAL_FAILURE(this->CheckSingleColumnStatisticsRequiredRead());
}

TYPED_TEST(TestPrimitiveParquetIO, SingleColumnRequiredTableRead) {
  ASSERT_NO_FATAL_FAILURE(this->CheckSingleColumnRequiredTableRead(1));
}

TYPED_TEST(TestPrimitiveParquetIO, SingleColumnRequiredChunkedRead) {
  ASSERT_NO_FATAL_FAILURE(this->CheckSingleColumnRequiredRead(4));
}

TYPED_TEST(TestPrimitiveParquetIO, SingleColumnRequiredChunkedTableRead) {
  ASSERT_NO_FATAL_FAILURE(this->CheckSingleColumnRequiredTableRead(4));
}

void MakeDateTimeTypesTable(std::shared_ptr<Table>* out, bool expected_micro = false) {
  using ::arrow::ArrayFromVector;

  std::vector<bool> is_valid = {true, true, true, false, true, true};

  // These are only types that roundtrip without modification
  auto f0 = field("f0", ::arrow::date32());
  auto f1 = field("f1", ::arrow::timestamp(TimeUnit::MILLI));
  auto f2 = field("f2", ::arrow::timestamp(TimeUnit::MICRO));
  auto f3 = field("f3", ::arrow::timestamp(TimeUnit::NANO));
  auto f3_x = field("f3", ::arrow::timestamp(TimeUnit::MICRO));
  auto f4 = field("f4", ::arrow::time32(TimeUnit::MILLI));
  auto f5 = field("f5", ::arrow::time64(TimeUnit::MICRO));
  auto f6 = field("f6", ::arrow::time64(TimeUnit::NANO));

  std::shared_ptr<::arrow::Schema> schema(
      new ::arrow::Schema({f0, f1, f2, (expected_micro ? f3_x : f3), f4, f5, f6}));

  std::vector<int32_t> t32_values = {1489269000, 1489270000, 1489271000,
                                     1489272000, 1489272000, 1489273000};
  std::vector<int64_t> t64_ns_values = {1489269000000, 1489270000000, 1489271000000,
                                        1489272000000, 1489272000000, 1489273000000};
  std::vector<int64_t> t64_us_values = {1489269000, 1489270000, 1489271000,
                                        1489272000, 1489272000, 1489273000};
  std::vector<int64_t> t64_ms_values = {1489269, 1489270, 1489271,
                                        1489272, 1489272, 1489273};

  std::shared_ptr<Array> a0, a1, a2, a3, a3_x, a4, a5, a6;
  ArrayFromVector<::arrow::Date32Type, int32_t>(f0->type(), is_valid, t32_values, &a0);
  ArrayFromVector<::arrow::TimestampType, int64_t>(f1->type(), is_valid, t64_ms_values,
                                                   &a1);
  ArrayFromVector<::arrow::TimestampType, int64_t>(f2->type(), is_valid, t64_us_values,
                                                   &a2);
  ArrayFromVector<::arrow::TimestampType, int64_t>(f3->type(), is_valid, t64_ns_values,
                                                   &a3);
  ArrayFromVector<::arrow::TimestampType, int64_t>(f3_x->type(), is_valid, t64_us_values,
                                                   &a3_x);
  ArrayFromVector<::arrow::Time32Type, int32_t>(f4->type(), is_valid, t32_values, &a4);
  ArrayFromVector<::arrow::Time64Type, int64_t>(f5->type(), is_valid, t64_us_values, &a5);
  ArrayFromVector<::arrow::Time64Type, int64_t>(f6->type(), is_valid, t64_ns_values, &a6);

  *out = Table::Make(schema, {a0, a1, a2, expected_micro ? a3_x : a3, a4, a5, a6});
}

TEST(TestArrowReadWrite, DateTimeTypes) {
  std::shared_ptr<Table> table, result, expected;

  // Parquet 2.6 nanoseconds are preserved
  MakeDateTimeTypesTable(&table);
  ASSERT_NO_FATAL_FAILURE(
      DoSimpleRoundtrip(table, false /* use_threads */, table->num_rows(), {}, &result));

  MakeDateTimeTypesTable(&expected, false);
  ASSERT_NO_FATAL_FAILURE(::arrow::AssertSchemaEqual(*expected->schema(),
                                                     *result->schema(),
                                                     /*check_metadata=*/false));
  ASSERT_NO_FATAL_FAILURE(::arrow::AssertTablesEqual(*expected, *result));

  // Parquet 2.4 nanoseconds are converted to microseconds
  auto parquet_version_2_4_properties = ::parquet::WriterProperties::Builder()
                                            .version(ParquetVersion::PARQUET_2_4)
                                            ->build();
  MakeDateTimeTypesTable(&expected, true);
  ASSERT_NO_FATAL_FAILURE(
      CheckConfiguredRoundtrip(table, expected, parquet_version_2_4_properties));
}

TEST(TestArrowReadWrite, UseDeprecatedInt96) {
  using ::arrow::ArrayFromVector;
  using ::arrow::field;
  using ::arrow::schema;

  std::vector<bool> is_valid = {true, true, true, false, true, true};

  auto t_s = ::arrow::timestamp(TimeUnit::SECOND);
  auto t_ms = ::arrow::timestamp(TimeUnit::MILLI);
  auto t_us = ::arrow::timestamp(TimeUnit::MICRO);
  auto t_ns = ::arrow::timestamp(TimeUnit::NANO);

  std::vector<int64_t> s_values = {1489269, 1489270, 1489271, 1489272, 1489272, 1489273};
  std::vector<int64_t> ms_values = {1489269000, 1489270000, 1489271000,
                                    1489272001, 1489272000, 1489273000};
  std::vector<int64_t> us_values = {1489269000000, 1489270000000, 1489271000000,
                                    1489272000001, 1489272000000, 1489273000000};
  std::vector<int64_t> ns_values = {1489269000000000LL, 1489270000000000LL,
                                    1489271000000000LL, 1489272000000001LL,
                                    1489272000000000LL, 1489273000000000LL};

  std::shared_ptr<Array> a_s, a_ms, a_us, a_ns;
  ArrayFromVector<::arrow::TimestampType, int64_t>(t_s, is_valid, s_values, &a_s);
  ArrayFromVector<::arrow::TimestampType, int64_t>(t_ms, is_valid, ms_values, &a_ms);
  ArrayFromVector<::arrow::TimestampType, int64_t>(t_us, is_valid, us_values, &a_us);
  ArrayFromVector<::arrow::TimestampType, int64_t>(t_ns, is_valid, ns_values, &a_ns);

  // Each input is typed with a unique TimeUnit
  auto input_schema = schema(
      {field("f_s", t_s), field("f_ms", t_ms), field("f_us", t_us), field("f_ns", t_ns)});
  auto input = Table::Make(input_schema, {a_s, a_ms, a_us, a_ns});

  // When reading parquet files, all int96 schema fields are converted to
  // timestamp nanoseconds
  auto ex_schema = schema({field("f_s", t_ns), field("f_ms", t_ns), field("f_us", t_ns),
                           field("f_ns", t_ns)});
  auto ex_result = Table::Make(ex_schema, {a_ns, a_ns, a_ns, a_ns});

  std::shared_ptr<Table> result;
  ASSERT_NO_FATAL_FAILURE(DoSimpleRoundtrip(
      input, false /* use_threads */, input->num_rows(), {}, &result,
      ArrowWriterProperties::Builder().enable_deprecated_int96_timestamps()->build()));

  ASSERT_NO_FATAL_FAILURE(::arrow::AssertSchemaEqual(*ex_result->schema(),
                                                     *result->schema(),
                                                     /*check_metadata=*/false));
  ASSERT_NO_FATAL_FAILURE(::arrow::AssertTablesEqual(*ex_result, *result));

  // Ensure enable_deprecated_int96_timestamps as precedence over
  // coerce_timestamps.
  ASSERT_NO_FATAL_FAILURE(DoSimpleRoundtrip(input, false /* use_threads */,
                                            input->num_rows(), {}, &result,
                                            ArrowWriterProperties::Builder()
                                                .enable_deprecated_int96_timestamps()
                                                ->coerce_timestamps(TimeUnit::MILLI)
                                                ->build()));

  ASSERT_NO_FATAL_FAILURE(::arrow::AssertSchemaEqual(*ex_result->schema(),
                                                     *result->schema(),
                                                     /*check_metadata=*/false));
  ASSERT_NO_FATAL_FAILURE(::arrow::AssertTablesEqual(*ex_result, *result));
}

TEST(TestArrowReadWrite, DownsampleDeprecatedInt96) {
  using ::arrow::ArrayFromJSON;
  using ::arrow::field;
  using ::arrow::schema;

  // Timestamp values at 2000-01-01 00:00:00,
  // then with increment unit of 1ns, 1us, 1ms and 1s.
  auto a_nano =
      ArrayFromJSON(timestamp(TimeUnit::NANO),
                    "[946684800000000000, 946684800000000001, 946684800000001000, "
                    "946684800001000000, 946684801000000000]");
  auto a_micro = ArrayFromJSON(timestamp(TimeUnit::MICRO),
                               "[946684800000000, 946684800000000, 946684800000001, "
                               "946684800001000, 946684801000000]");
  auto a_milli = ArrayFromJSON(
      timestamp(TimeUnit::MILLI),
      "[946684800000, 946684800000, 946684800000, 946684800001, 946684801000]");
  auto a_second =
      ArrayFromJSON(timestamp(TimeUnit::SECOND),
                    "[946684800, 946684800, 946684800, 946684800, 946684801]");

  ASSERT_NO_FATAL_FAILURE(DownsampleInt96RoundTrip(a_nano, a_nano, TimeUnit::NANO));
  ASSERT_NO_FATAL_FAILURE(DownsampleInt96RoundTrip(a_nano, a_micro, TimeUnit::MICRO));
  ASSERT_NO_FATAL_FAILURE(DownsampleInt96RoundTrip(a_nano, a_milli, TimeUnit::MILLI));
  ASSERT_NO_FATAL_FAILURE(DownsampleInt96RoundTrip(a_nano, a_second, TimeUnit::SECOND));
}

TEST(TestArrowReadWrite, CoerceTimestamps) {
  using ::arrow::ArrayFromVector;
  using ::arrow::field;

  std::vector<bool> is_valid = {true, true, true, false, true, true};

  auto t_s = ::arrow::timestamp(TimeUnit::SECOND);
  auto t_ms = ::arrow::timestamp(TimeUnit::MILLI);
  auto t_us = ::arrow::timestamp(TimeUnit::MICRO);
  auto t_ns = ::arrow::timestamp(TimeUnit::NANO);

  std::vector<int64_t> s_values = {1489269, 1489270, 1489271, 1489272, 1489272, 1489273};
  std::vector<int64_t> ms_values = {1489269000, 1489270000, 1489271000,
                                    1489272001, 1489272000, 1489273000};
  std::vector<int64_t> us_values = {1489269000000, 1489270000000, 1489271000000,
                                    1489272000001, 1489272000000, 1489273000000};
  std::vector<int64_t> ns_values = {1489269000000000LL, 1489270000000000LL,
                                    1489271000000000LL, 1489272000000001LL,
                                    1489272000000000LL, 1489273000000000LL};

  std::shared_ptr<Array> a_s, a_ms, a_us, a_ns;
  ArrayFromVector<::arrow::TimestampType, int64_t>(t_s, is_valid, s_values, &a_s);
  ArrayFromVector<::arrow::TimestampType, int64_t>(t_ms, is_valid, ms_values, &a_ms);
  ArrayFromVector<::arrow::TimestampType, int64_t>(t_us, is_valid, us_values, &a_us);
  ArrayFromVector<::arrow::TimestampType, int64_t>(t_ns, is_valid, ns_values, &a_ns);

  // Input table, all data as is
  auto s1 = ::arrow::schema(
      {field("f_s", t_s), field("f_ms", t_ms), field("f_us", t_us), field("f_ns", t_ns)});
  auto input = Table::Make(s1, {a_s, a_ms, a_us, a_ns});

  // Result when coercing to milliseconds
  auto s2 = ::arrow::schema({field("f_s", t_ms), field("f_ms", t_ms), field("f_us", t_ms),
                             field("f_ns", t_ms)});
  auto ex_milli_result = Table::Make(s2, {a_ms, a_ms, a_ms, a_ms});
  std::shared_ptr<Table> milli_result;
  ASSERT_NO_FATAL_FAILURE(DoSimpleRoundtrip(
      input, false /* use_threads */, input->num_rows(), {}, &milli_result,
      ArrowWriterProperties::Builder().coerce_timestamps(TimeUnit::MILLI)->build()));
  ASSERT_NO_FATAL_FAILURE(::arrow::AssertSchemaEqual(*ex_milli_result->schema(),
                                                     *milli_result->schema(),
                                                     /*check_metadata=*/false));
  ASSERT_NO_FATAL_FAILURE(::arrow::AssertTablesEqual(*ex_milli_result, *milli_result));

  // Result when coercing to microseconds
  auto s3 = ::arrow::schema({field("f_s", t_us), field("f_ms", t_us), field("f_us", t_us),
                             field("f_ns", t_us)});
  auto ex_micro_result = Table::Make(s3, {a_us, a_us, a_us, a_us});
  std::shared_ptr<Table> micro_result;
  ASSERT_NO_FATAL_FAILURE(DoSimpleRoundtrip(
      input, false /* use_threads */, input->num_rows(), {}, &micro_result,
      ArrowWriterProperties::Builder().coerce_timestamps(TimeUnit::MICRO)->build()));
  ASSERT_NO_FATAL_FAILURE(::arrow::AssertSchemaEqual(*ex_micro_result->schema(),
                                                     *micro_result->schema(),
                                                     /*check_metadata=*/false));
  ASSERT_NO_FATAL_FAILURE(::arrow::AssertTablesEqual(*ex_micro_result, *micro_result));
}

TEST(TestArrowReadWrite, CoerceTimestampsLosePrecision) {
  using ::arrow::ArrayFromVector;
  using ::arrow::field;

  // PARQUET-1078, coerce Arrow timestamps to either TIMESTAMP_MILLIS or TIMESTAMP_MICROS
  std::vector<bool> is_valid = {true, true, true, false, true, true};

  auto t_s = ::arrow::timestamp(TimeUnit::SECOND);
  auto t_ms = ::arrow::timestamp(TimeUnit::MILLI);
  auto t_us = ::arrow::timestamp(TimeUnit::MICRO);
  auto t_ns = ::arrow::timestamp(TimeUnit::NANO);

  std::vector<int64_t> s_values = {1489269, 1489270, 1489271, 1489272, 1489272, 1489273};
  std::vector<int64_t> ms_values = {1489269001, 1489270001, 1489271001,
                                    1489272001, 1489272001, 1489273001};
  std::vector<int64_t> us_values = {1489269000001, 1489270000001, 1489271000001,
                                    1489272000001, 1489272000001, 1489273000001};
  std::vector<int64_t> ns_values = {1489269000000001LL, 1489270000000001LL,
                                    1489271000000001LL, 1489272000000001LL,
                                    1489272000000001LL, 1489273000000001LL};

  std::shared_ptr<Array> a_s, a_ms, a_us, a_ns;
  ArrayFromVector<::arrow::TimestampType, int64_t>(t_s, is_valid, s_values, &a_s);
  ArrayFromVector<::arrow::TimestampType, int64_t>(t_ms, is_valid, ms_values, &a_ms);
  ArrayFromVector<::arrow::TimestampType, int64_t>(t_us, is_valid, us_values, &a_us);
  ArrayFromVector<::arrow::TimestampType, int64_t>(t_ns, is_valid, ns_values, &a_ns);

  auto s1 = ::arrow::schema({field("f_s", t_s)});
  auto s2 = ::arrow::schema({field("f_ms", t_ms)});
  auto s3 = ::arrow::schema({field("f_us", t_us)});
  auto s4 = ::arrow::schema({field("f_ns", t_ns)});

  auto t1 = Table::Make(s1, {a_s});
  auto t2 = Table::Make(s2, {a_ms});
  auto t3 = Table::Make(s3, {a_us});
  auto t4 = Table::Make(s4, {a_ns});

  // OK to write to millis
  auto coerce_millis =
      (ArrowWriterProperties::Builder().coerce_timestamps(TimeUnit::MILLI)->build());
  ASSERT_OK_NO_THROW(WriteTable(*t1, ::arrow::default_memory_pool(), CreateOutputStream(),
                                10, default_writer_properties(), coerce_millis));

  ASSERT_OK_NO_THROW(WriteTable(*t2, ::arrow::default_memory_pool(), CreateOutputStream(),
                                10, default_writer_properties(), coerce_millis));

  // Loss of precision
  ASSERT_RAISES(Invalid,
                WriteTable(*t3, ::arrow::default_memory_pool(), CreateOutputStream(), 10,
                           default_writer_properties(), coerce_millis));
  ASSERT_RAISES(Invalid,
                WriteTable(*t4, ::arrow::default_memory_pool(), CreateOutputStream(), 10,
                           default_writer_properties(), coerce_millis));

  // OK to lose micros/nanos -> millis precision if we explicitly allow it
  auto allow_truncation_to_millis = (ArrowWriterProperties::Builder()
                                         .coerce_timestamps(TimeUnit::MILLI)
                                         ->allow_truncated_timestamps()
                                         ->build());
  ASSERT_OK_NO_THROW(WriteTable(*t3, ::arrow::default_memory_pool(), CreateOutputStream(),
                                10, default_writer_properties(),
                                allow_truncation_to_millis));
  ASSERT_OK_NO_THROW(WriteTable(*t4, ::arrow::default_memory_pool(), CreateOutputStream(),
                                10, default_writer_properties(),
                                allow_truncation_to_millis));

  // OK to write to micros
  auto coerce_micros =
      (ArrowWriterProperties::Builder().coerce_timestamps(TimeUnit::MICRO)->build());
  ASSERT_OK_NO_THROW(WriteTable(*t1, ::arrow::default_memory_pool(), CreateOutputStream(),
                                10, default_writer_properties(), coerce_micros));
  ASSERT_OK_NO_THROW(WriteTable(*t2, ::arrow::default_memory_pool(), CreateOutputStream(),
                                10, default_writer_properties(), coerce_micros));
  ASSERT_OK_NO_THROW(WriteTable(*t3, ::arrow::default_memory_pool(), CreateOutputStream(),
                                10, default_writer_properties(), coerce_micros));

  // Loss of precision
  ASSERT_RAISES(Invalid,
                WriteTable(*t4, ::arrow::default_memory_pool(), CreateOutputStream(), 10,
                           default_writer_properties(), coerce_micros));

  // OK to lose nanos -> micros precision if we explicitly allow it
  auto allow_truncation_to_micros = (ArrowWriterProperties::Builder()
                                         .coerce_timestamps(TimeUnit::MICRO)
                                         ->allow_truncated_timestamps()
                                         ->build());
  ASSERT_OK_NO_THROW(WriteTable(*t4, ::arrow::default_memory_pool(), CreateOutputStream(),
                                10, default_writer_properties(),
                                allow_truncation_to_micros));
}

TEST(TestArrowReadWrite, FlbaTimestampConversionValues) {
  auto node =
      PrimitiveNode::Make("ts", Repetition::REQUIRED,
                          LogicalType::Timestamp(true, LogicalType::TimeUnit::MICROS),
                          ParquetType::FIXED_LEN_BYTE_ARRAY, /*length=*/12);
  auto file_schema = std::static_pointer_cast<GroupNode>(
      GroupNode::Make("schema", Repetition::REQUIRED, {node}));

  // Little-endian 96-bit values: 1,000,000 and -1,000,000 (both fit int64),
  // 2^64 (overflows INT64_MAX), and -2^64 (underflows INT64_MIN).
  uint8_t pos_in_range[12] = {0x40, 0x42, 0x0f, 0, 0, 0, 0, 0, 0, 0, 0, 0};
  uint8_t neg_in_range[12] = {0xc0, 0xbd, 0xf0, 0xff, 0xff, 0xff,
                              0xff, 0xff, 0xff, 0xff, 0xff, 0xff};
  uint8_t overflow[12] = {0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0};
  uint8_t neg_overflow[12] = {0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff};
  FLBA values[4] = {FLBA(pos_in_range), FLBA(neg_in_range), FLBA(overflow),
                    FLBA(neg_overflow)};

  auto sink = CreateOutputStream();
  auto writer = ParquetFileWriter::Open(sink, file_schema);
  RowGroupWriter* rg_writer = writer->AppendRowGroup();
  auto* col_writer = dynamic_cast<TypedColumnWriter<FLBAType>*>(rg_writer->NextColumn());
  ASSERT_NE(col_writer, nullptr);
  col_writer->WriteBatch(4, nullptr, nullptr, values);
  col_writer->Close();
  rg_writer->Close();
  writer->Close();
  ASSERT_OK_AND_ASSIGN(auto buffer, sink->Finish());

  auto read_table =
      [&buffer](ArrowReaderProperties props) -> Result<std::shared_ptr<Table>> {
    FileReaderBuilder builder;
    RETURN_NOT_OK(builder.Open(std::make_shared<BufferReader>(buffer)));
    std::unique_ptr<FileReader> reader;
    RETURN_NOT_OK(builder.properties(props)->Build(&reader));
    return reader->ReadTable();
  };

  // Convert, error on overflow (default): the out-of-range rows fail the read.
  {
    ArrowReaderProperties props;
    EXPECT_RAISES_WITH_MESSAGE_THAT(
        Invalid, ::testing::HasSubstr("does not fit in a 64-bit Arrow timestamp"),
        read_table(props));
  }

  // Conversion disabled: raw, lossless FixedSizeBinary(12).
  {
    ArrowReaderProperties props;
    props.set_convert_flba_timestamps(false);
    ASSERT_OK_AND_ASSIGN(auto table, read_table(props));
    ASSERT_OK(table->ValidateFull());
    ASSERT_EQ(::arrow::Type::FIXED_SIZE_BINARY, table->schema()->field(0)->type()->id());
    const auto& raw =
        checked_cast<const ::arrow::FixedSizeBinaryArray&>(*table->column(0)->chunk(0));
    for (int64_t i = 0; i < raw.length(); ++i) {
      ASSERT_EQ(std::string_view(reinterpret_cast<const char*>(values[i].ptr), 12),
                raw.GetView(i));
    }
  }

  // Convert, clamp on overflow: in-range value is exact; positive overflow clamps
  // to INT64_MAX and negative overflow clamps to INT64_MIN.
  {
    ArrowReaderProperties props;
    props.set_flba_timestamp_clamp_on_overflow(true);
    ASSERT_OK_AND_ASSIGN(auto table, read_table(props));
    ASSERT_OK(table->ValidateFull());
    ASSERT_EQ(*::arrow::timestamp(TimeUnit::MICRO, "UTC"),
              *table->schema()->field(0)->type());
    auto ts =
        std::static_pointer_cast<::arrow::TimestampArray>(table->column(0)->chunk(0));
    ASSERT_EQ(4, ts->length());
    ASSERT_EQ(1000000, ts->Value(0));
    ASSERT_EQ(-1000000, ts->Value(1));
    ASSERT_EQ(INT64_MAX, ts->Value(2));
    ASSERT_EQ(INT64_MIN, ts->Value(3));
  }
}

TEST(TestArrowReadWrite, FlbaTimestampIntegration) {
  ArrowReaderProperties props;
  props.set_flba_timestamp_clamp_on_overflow(true);
  ASSERT_OK_AND_ASSIGN(
      auto reader,
      FileReader::Make(::arrow::default_memory_pool(),
                       ParquetFileReader::OpenFile(
                           test::get_data_file("flba12_timestamp.parquet"), false),
                       props));
  ASSERT_OK_AND_ASSIGN(auto actual, reader->ReadTable());
  ASSERT_OK(actual->ValidateFull());

  auto expected_schema = ::arrow::schema({
      ::arrow::field("timestamp_millis", ::arrow::timestamp(TimeUnit::MILLI, "UTC")),
      ::arrow::field("timestamp_micros", ::arrow::timestamp(TimeUnit::MICRO, "UTC")),
      ::arrow::field("timestamp_nanos", ::arrow::timestamp(TimeUnit::NANO, "UTC")),
  });
  std::shared_ptr<Array> expected_millis;
  ::arrow::ArrayFromVector<::arrow::TimestampType, int64_t>(
      expected_schema->field(0)->type(),
      {0, 1000, -1000, 9223372036000, 253402300799000, -62135596800000},
      &expected_millis);
  std::shared_ptr<Array> expected_micros;
  ::arrow::ArrayFromVector<::arrow::TimestampType, int64_t>(
      expected_schema->field(1)->type(),
      {0, 1000000, -1000000, 9223372036000000, 253402300799000000, -62135596800000000},
      &expected_micros);
  std::shared_ptr<Array> expected_nanos;
  ::arrow::ArrayFromVector<::arrow::TimestampType, int64_t>(
      expected_schema->field(2)->type(),
      {0, 1000000000, -1000000000, 9223372036000000000, INT64_MAX, INT64_MIN},
      &expected_nanos);
  auto expected =
      Table::Make(expected_schema, {expected_millis, expected_micros, expected_nanos});
  ASSERT_NO_FATAL_FAILURE(::arrow::AssertTablesEqual(*expected, *actual));
}

TEST(TestArrowReadWrite, ImplicitSecondToMillisecondTimestampCoercion) {
  using ::arrow::ArrayFromVector;
  using ::arrow::field;
  using ::arrow::schema;

  std::vector<bool> is_valid = {true, true, true, false, true, true};

  auto t_s = ::arrow::timestamp(TimeUnit::SECOND);
  auto t_ms = ::arrow::timestamp(TimeUnit::MILLI);

  std::vector<int64_t> s_values = {1489269, 1489270, 1489271, 1489272, 1489272, 1489273};
  std::vector<int64_t> ms_values = {1489269000, 1489270000, 1489271000,
                                    1489272000, 1489272000, 1489273000};

  std::shared_ptr<Array> a_s, a_ms;
  ArrayFromVector<::arrow::TimestampType, int64_t>(t_s, is_valid, s_values, &a_s);
  ArrayFromVector<::arrow::TimestampType, int64_t>(t_ms, is_valid, ms_values, &a_ms);

  auto si = schema({field("timestamp", t_s)});
  auto sx = schema({field("timestamp", t_ms)});

  auto ti = Table::Make(si, {a_s});   // input
  auto tx = Table::Make(sx, {a_ms});  // expected output
  std::shared_ptr<Table> to;          // actual output

  // default properties (without explicit coercion instructions) used ...
  ASSERT_NO_FATAL_FAILURE(
      DoSimpleRoundtrip(ti, false /* use_threads */, ti->num_rows(), {}, &to));
  ASSERT_NO_FATAL_FAILURE(::arrow::AssertSchemaEqual(*tx->schema(), *to->schema(),
                                                     /*check_metadata=*/false));
  ASSERT_NO_FATAL_FAILURE(::arrow::AssertTablesEqual(*tx, *to));
}

TEST(TestArrowReadWrite, TimestampCoercionOverflow) {
  using ::arrow::ArrayFromVector;
  using ::arrow::field;
  using ::arrow::schema;
  auto t_s = ::arrow::timestamp(TimeUnit::SECOND);
  std::vector<int64_t> overflow_values = {9223372036854776LL};
  std::vector<bool> is_valid = {true};
  std::shared_ptr<Array> a_s;
  ArrayFromVector<::arrow::TimestampType, int64_t>(t_s, is_valid, overflow_values, &a_s);

  auto s = schema({field("timestamp", t_s)});
  auto table = Table::Make(s, {a_s});

  for (auto unit : {TimeUnit::SECOND, TimeUnit::MILLI, TimeUnit::MICRO, TimeUnit::NANO}) {
    if (unit == TimeUnit::SECOND) {
      ASSERT_RAISES(Invalid, WriteTable(*table, default_memory_pool(),
                                        CreateOutputStream(), table->num_rows()));
    } else {
      auto coerce_props =
          ArrowWriterProperties::Builder().coerce_timestamps(unit)->build();
      ASSERT_RAISES(Invalid, WriteTable(*table, default_memory_pool(),
                                        CreateOutputStream(), table->num_rows(),
                                        default_writer_properties(), coerce_props));
    }
  }

  std::vector<bool> null_valid = {false};
  std::shared_ptr<Array> a_null;
  ArrayFromVector<::arrow::TimestampType, int64_t>(t_s, null_valid, overflow_values,
                                                   &a_null);
  auto null_table = Table::Make(s, {a_null});
  ASSERT_OK_NO_THROW(WriteTable(*null_table, default_memory_pool(), CreateOutputStream(),
                                null_table->num_rows()));
}

TEST(TestArrowReadWrite, ParquetVersionTimestampDifferences) {
  using ::arrow::ArrayFromVector;
  using ::arrow::field;
  using ::arrow::schema;

  auto t_s = ::arrow::timestamp(TimeUnit::SECOND);
  auto t_ms = ::arrow::timestamp(TimeUnit::MILLI);
  auto t_us = ::arrow::timestamp(TimeUnit::MICRO);
  auto t_ns = ::arrow::timestamp(TimeUnit::NANO);

  const int N = 24;
  int64_t instant = INT64_C(1262304000);  // 2010-01-01T00:00:00 seconds offset
  std::vector<int64_t> d_s, d_ms, d_us, d_ns;
  for (int i = 0; i < N; ++i) {
    d_s.push_back(instant);
    d_ms.push_back(instant * INT64_C(1000));
    d_us.push_back(instant * INT64_C(1000000));
    d_ns.push_back(instant * INT64_C(1000000000));
    instant += 3600;
  }

  std::shared_ptr<Array> a_s, a_ms, a_us, a_ns;
  ArrayFromVector<::arrow::TimestampType, int64_t>(t_s, d_s, &a_s);
  ArrayFromVector<::arrow::TimestampType, int64_t>(t_ms, d_ms, &a_ms);
  ArrayFromVector<::arrow::TimestampType, int64_t>(t_us, d_us, &a_us);
  ArrayFromVector<::arrow::TimestampType, int64_t>(t_ns, d_ns, &a_ns);

  auto input_schema = schema({field("ts:s", t_s), field("ts:ms", t_ms),
                              field("ts:us", t_us), field("ts:ns", t_ns)});
  auto input_table = Table::Make(input_schema, {a_s, a_ms, a_us, a_ns});

  auto parquet_version_1_properties = ::parquet::WriterProperties::Builder()
                                          .version(ParquetVersion::PARQUET_1_0)
                                          ->build();
  ARROW_SUPPRESS_DEPRECATION_WARNING
  auto parquet_version_2_4_properties = ::parquet::WriterProperties::Builder()
                                            .version(ParquetVersion::PARQUET_2_4)
                                            ->build();
  auto parquet_version_2_6_properties = ::parquet::WriterProperties::Builder()
                                            .version(ParquetVersion::PARQUET_2_6)
                                            ->build();
  const std::vector<std::shared_ptr<WriterProperties>> all_properties = {
      parquet_version_1_properties, parquet_version_2_4_properties,
      parquet_version_2_6_properties};

  {
    // Using Parquet version 1.0 and 2.4 defaults, seconds should be coerced to
    // milliseconds and nanoseconds should be coerced to microseconds
    auto expected_schema = schema({field("ts:s", t_ms), field("ts:ms", t_ms),
                                   field("ts:us", t_us), field("ts:ns", t_us)});
    auto expected_table = Table::Make(expected_schema, {a_ms, a_ms, a_us, a_us});
    ASSERT_NO_FATAL_FAILURE(CheckConfiguredRoundtrip(input_table, expected_table,
                                                     parquet_version_1_properties));
    ASSERT_NO_FATAL_FAILURE(CheckConfiguredRoundtrip(input_table, expected_table,
                                                     parquet_version_2_4_properties));
  }
  {
    // Using Parquet version 2.6 defaults, seconds should be coerced to
    // milliseconds and nanoseconds should be retained
    auto expected_schema = schema({field("ts:s", t_ms), field("ts:ms", t_ms),
                                   field("ts:us", t_us), field("ts:ns", t_ns)});
    auto expected_table = Table::Make(expected_schema, {a_ms, a_ms, a_us, a_ns});
    ASSERT_NO_FATAL_FAILURE(CheckConfiguredRoundtrip(input_table, expected_table,
                                                     parquet_version_2_6_properties));
  }

  auto arrow_coerce_to_seconds_properties =
      ArrowWriterProperties::Builder().coerce_timestamps(TimeUnit::SECOND)->build();
  auto arrow_coerce_to_millis_properties =
      ArrowWriterProperties::Builder().coerce_timestamps(TimeUnit::MILLI)->build();
  auto arrow_coerce_to_micros_properties =
      ArrowWriterProperties::Builder().coerce_timestamps(TimeUnit::MICRO)->build();
  auto arrow_coerce_to_nanos_properties =
      ArrowWriterProperties::Builder().coerce_timestamps(TimeUnit::NANO)->build();

  for (const auto& properties : all_properties) {
    // Using all Parquet versions, coercing to milliseconds or microseconds is allowed
    ARROW_SCOPED_TRACE("format = ", ParquetVersionToString(properties->version()));
    auto expected_schema = schema({field("ts:s", t_ms), field("ts:ms", t_ms),
                                   field("ts:us", t_ms), field("ts:ns", t_ms)});
    auto expected_table = Table::Make(expected_schema, {a_ms, a_ms, a_ms, a_ms});
    ASSERT_NO_FATAL_FAILURE(CheckConfiguredRoundtrip(
        input_table, expected_table, properties, arrow_coerce_to_millis_properties));

    expected_schema = schema({field("ts:s", t_us), field("ts:ms", t_us),
                              field("ts:us", t_us), field("ts:ns", t_us)});
    expected_table = Table::Make(expected_schema, {a_us, a_us, a_us, a_us});
    ASSERT_NO_FATAL_FAILURE(CheckConfiguredRoundtrip(
        input_table, expected_table, properties, arrow_coerce_to_micros_properties));

    // Neither Parquet version allows coercing to seconds
    std::shared_ptr<Table> actual_table;
    ASSERT_RAISES(NotImplemented,
                  WriteTable(*input_table, ::arrow::default_memory_pool(),
                             CreateOutputStream(), input_table->num_rows(), properties,
                             arrow_coerce_to_seconds_properties));
  }
  // Using Parquet versions 1.0 and 2.4, coercing to (int64) nanoseconds is not allowed
  for (const auto& properties :
       {parquet_version_1_properties, parquet_version_2_4_properties}) {
    ARROW_SCOPED_TRACE("format = ", ParquetVersionToString(properties->version()));
    std::shared_ptr<Table> actual_table;
    ASSERT_RAISES(NotImplemented,
                  WriteTable(*input_table, ::arrow::default_memory_pool(),
                             CreateOutputStream(), input_table->num_rows(), properties,
                             arrow_coerce_to_nanos_properties));
  }
  // Using Parquet version 2.6, coercing to (int64) nanoseconds is allowed
  for (const auto& properties : {parquet_version_2_6_properties}) {
    ARROW_SCOPED_TRACE("format = ", ParquetVersionToString(properties->version()));
    auto expected_schema = schema({field("ts:s", t_ns), field("ts:ms", t_ns),
                                   field("ts:us", t_ns), field("ts:ns", t_ns)});
    auto expected_table = Table::Make(expected_schema, {a_ns, a_ns, a_ns, a_ns});
    ASSERT_NO_FATAL_FAILURE(CheckConfiguredRoundtrip(
        input_table, expected_table, properties, arrow_coerce_to_nanos_properties));
  }

  // Using all Parquet versions, coercing to nanoseconds is allowed if Int96
  // storage is used
  auto arrow_enable_int96_properties =
      ArrowWriterProperties::Builder().enable_deprecated_int96_timestamps()->build();
  for (const auto& properties : all_properties) {
    ARROW_SCOPED_TRACE("format = ", ParquetVersionToString(properties->version()));
    auto expected_schema = schema({field("ts:s", t_ns), field("ts:ms", t_ns),
                                   field("ts:us", t_ns), field("ts:ns", t_ns)});
    auto expected_table = Table::Make(expected_schema, {a_ns, a_ns, a_ns, a_ns});
    ASSERT_NO_FATAL_FAILURE(CheckConfiguredRoundtrip(
        input_table, expected_table, properties, arrow_enable_int96_properties));
  }
}

TEST(TestArrowReadWrite, ConvertedDateTimeTypes) {
  using ::arrow::ArrayFromVector;

  std::vector<bool> is_valid = {true, true, true, false, true, true};

  auto f0 = field("f0", ::arrow::date64());
  auto f1 = field("f1", ::arrow::time32(TimeUnit::SECOND));
  auto f2 = field("f2", ::arrow::date64());
  auto f3 = field("f3", ::arrow::time32(TimeUnit::SECOND));

  auto schema = ::arrow::schema({f0, f1, f2, f3});

  std::vector<int64_t> a0_values = {1489190400000, 1489276800000, 1489363200000,
                                    1489449600000, 1489536000000, 1489622400000};
  std::vector<int32_t> a1_values = {0, 1, 2, 3, 4, 5};

  std::shared_ptr<Array> a0, a1, a0_nonnull, a1_nonnull, x0, x1, x0_nonnull, x1_nonnull;

  ArrayFromVector<::arrow::Date64Type, int64_t>(f0->type(), is_valid, a0_values, &a0);
  ArrayFromVector<::arrow::Date64Type, int64_t>(f0->type(), a0_values, &a0_nonnull);

  ArrayFromVector<::arrow::Time32Type, int32_t>(f1->type(), is_valid, a1_values, &a1);
  ArrayFromVector<::arrow::Time32Type, int32_t>(f1->type(), a1_values, &a1_nonnull);

  auto table = Table::Make(schema, {a0, a1, a0_nonnull, a1_nonnull});

  // Expected schema and values
  auto e0 = field("f0", ::arrow::date32());
  auto e1 = field("f1", ::arrow::time32(TimeUnit::MILLI));
  auto e2 = field("f2", ::arrow::date32());
  auto e3 = field("f3", ::arrow::time32(TimeUnit::MILLI));
  auto ex_schema = ::arrow::schema({e0, e1, e2, e3});

  std::vector<int32_t> x0_values = {17236, 17237, 17238, 17239, 17240, 17241};
  std::vector<int32_t> x1_values = {0, 1000, 2000, 3000, 4000, 5000};
  ArrayFromVector<::arrow::Date32Type, int32_t>(e0->type(), is_valid, x0_values, &x0);
  ArrayFromVector<::arrow::Date32Type, int32_t>(e0->type(), x0_values, &x0_nonnull);

  ArrayFromVector<::arrow::Time32Type, int32_t>(e1->type(), is_valid, x1_values, &x1);
  ArrayFromVector<::arrow::Time32Type, int32_t>(e1->type(), x1_values, &x1_nonnull);

  auto ex_table = Table::Make(ex_schema, {x0, x1, x0_nonnull, x1_nonnull});

  std::shared_ptr<Table> result;
  ASSERT_NO_FATAL_FAILURE(
      DoSimpleRoundtrip(table, false /* use_threads */, table->num_rows(), {}, &result));

  ASSERT_NO_FATAL_FAILURE(::arrow::AssertSchemaEqual(*ex_table->schema(),
                                                     *result->schema(),
                                                     /*check_metadata=*/false));
  ASSERT_NO_FATAL_FAILURE(::arrow::AssertTablesEqual(*ex_table, *result));
}

void MakeDoubleTable(int num_columns, int num_rows, int nchunks,
                     std::shared_ptr<Table>* out) {
  std::vector<std::shared_ptr<::arrow::ChunkedArray>> columns(num_columns);
  std::vector<std::shared_ptr<::arrow::Field>> fields(num_columns);

  for (int i = 0; i < num_columns; ++i) {
    std::vector<std::shared_ptr<Array>> arrays;
    std::shared_ptr<Array> values;
    ASSERT_OK(NullableArray<::arrow::DoubleType>(num_rows, num_rows / 10,
                                                 static_cast<uint32_t>(i), &values));
    std::stringstream ss;
    ss << "col" << i;

    for (int j = 0; j < nchunks; ++j) {
      arrays.push_back(values);
    }
    columns[i] = std::make_shared<ChunkedArray>(arrays);
    fields[i] = ::arrow::field(ss.str(), values->type());
  }
  auto schema = std::make_shared<::arrow::Schema>(fields);
  *out = Table::Make(schema, columns, num_rows);
}

void MakeSimpleListArray(int num_rows, int max_value_length, const std::string& item_name,
                         std::shared_ptr<DataType>* out_type,
                         std::shared_ptr<Array>* out_array) {
  std::vector<int32_t> length_draws;
  randint(num_rows, 0, max_value_length, &length_draws);

  std::vector<int32_t> offset_values;

  // Make sure some of them are length 0
  int32_t total_elements = 0;
  for (size_t i = 0; i < length_draws.size(); ++i) {
    if (length_draws[i] < max_value_length / 10) {
      length_draws[i] = 0;
    }
    offset_values.push_back(total_elements);
    total_elements += length_draws[i];
  }
  offset_values.push_back(total_elements);

  std::vector<int8_t> value_draws;
  randint(total_elements, 0, 100, &value_draws);

  std::vector<bool> is_valid;
  random_is_valid(total_elements, 0.1, &is_valid);

  std::shared_ptr<Array> values, offsets;
  ::arrow::ArrayFromVector<::arrow::Int8Type, int8_t>(::arrow::int8(), is_valid,
                                                      value_draws, &values);
  ::arrow::ArrayFromVector<::arrow::Int32Type, int32_t>(offset_values, &offsets);

  *out_type = ::arrow::list(::arrow::field(item_name, ::arrow::int8()));
  *out_array = std::make_shared<ListArray>(*out_type, offsets->length() - 1,
                                           offsets->data()->buffers[1], values);
}

TEST(TestArrowReadWrite, MultithreadedRead) {
  const int num_columns = 20;
  const int num_rows = 1000;
  const bool use_threads = true;

  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(MakeDoubleTable(num_columns, num_rows, 1, &table));

  std::shared_ptr<Table> result;
  ASSERT_NO_FATAL_FAILURE(
      DoSimpleRoundtrip(table, use_threads, table->num_rows(), {}, &result));

  ASSERT_NO_FATAL_FAILURE(::arrow::AssertTablesEqual(*table, *result));
}

TEST(TestArrowReadWrite, ReadSingleRowGroup) {
  const int num_columns = 10;
  const int num_rows = 100;

  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(MakeDoubleTable(num_columns, num_rows, 1, &table));

  std::shared_ptr<Buffer> buffer;
  ASSERT_NO_FATAL_FAILURE(WriteTableToBuffer(table, num_rows / 2,
                                             default_arrow_writer_properties(), &buffer));

  ASSERT_OK_AND_ASSIGN(auto reader, OpenFile(std::make_shared<BufferReader>(buffer),
                                             ::arrow::default_memory_pool()));

  ASSERT_EQ(2, reader->num_row_groups());

  std::shared_ptr<Table> r2;
  // Read everything
  ASSERT_OK_AND_ASSIGN(auto r1, reader->ReadRowGroup(0));
  ASSERT_OK_NO_THROW(reader->RowGroup(1)->ReadTable(&r2));
  ASSERT_OK_AND_ASSIGN(auto r3, reader->ReadRowGroups({0, 1}));
  ASSERT_OK_AND_ASSIGN(auto r4, reader->ReadRowGroups({1}));

  std::shared_ptr<Table> concatenated;

  ASSERT_OK_AND_ASSIGN(concatenated, ::arrow::ConcatenateTables({r1, r2}));
  AssertTablesEqual(*concatenated, *table, /*same_chunk_layout=*/false);

  AssertTablesEqual(*table, *r3, /*same_chunk_layout=*/false);
  ASSERT_TRUE(r2->Equals(*r4));
  ASSERT_OK_AND_ASSIGN(concatenated, ::arrow::ConcatenateTables({r1, r4}));

  AssertTablesEqual(*table, *concatenated, /*same_chunk_layout=*/false);
}

//  Exercise reading table manually with nested RowGroup and Column loops, i.e.
//
//  for (int i = 0; i < n_row_groups; i++)
//    for (int j = 0; j < n_cols; j++)
//      reader->RowGroup(i)->Column(j)->Read(&chunked_array);
::arrow::Result<std::shared_ptr<Table>> ReadTableManually(FileReader* reader) {
  std::vector<std::shared_ptr<Table>> tables;

  std::shared_ptr<::arrow::Schema> schema;
  RETURN_NOT_OK(reader->GetSchema(&schema));

  int n_row_groups = reader->num_row_groups();
  int n_columns = schema->num_fields();
  for (int i = 0; i < n_row_groups; i++) {
    std::vector<std::shared_ptr<ChunkedArray>> columns{static_cast<size_t>(n_columns)};

    for (int j = 0; j < n_columns; j++) {
      RETURN_NOT_OK(reader->RowGroup(i)->Column(j)->Read(&columns[j]));
    }

    tables.push_back(Table::Make(schema, columns));
  }

  return ConcatenateTables(tables);
}

TEST(TestArrowReadWrite, ReadTableManually) {
  const int num_columns = 1;
  const int num_rows = 128;

  std::shared_ptr<Table> expected;
  ASSERT_NO_FATAL_FAILURE(MakeDoubleTable(num_columns, num_rows, 1, &expected));

  std::shared_ptr<Buffer> buffer;
  ASSERT_NO_FATAL_FAILURE(WriteTableToBuffer(expected, num_rows / 2,
                                             default_arrow_writer_properties(), &buffer));

  ASSERT_OK_AND_ASSIGN(auto reader, OpenFile(std::make_shared<BufferReader>(buffer),
                                             ::arrow::default_memory_pool()));

  ASSERT_EQ(2, reader->num_row_groups());

  ASSERT_OK_AND_ASSIGN(auto actual, ReadTableManually(reader.get()));

  AssertTablesEqual(*actual, *expected, /*same_chunk_layout=*/false);
}

void TestGetRecordBatchReader(
    ArrowReaderProperties properties = default_arrow_reader_properties()) {
  const int num_columns = 20;
  const int num_rows = 1000;
  const int batch_size = 100;

  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(MakeDoubleTable(num_columns, num_rows, 1, &table));

  std::shared_ptr<Buffer> buffer;
  ASSERT_NO_FATAL_FAILURE(WriteTableToBuffer(table, num_rows / 2,
                                             default_arrow_writer_properties(), &buffer));

  properties.set_batch_size(batch_size);

  std::unique_ptr<FileReader> reader;
  FileReaderBuilder builder;
  ASSERT_OK(builder.Open(std::make_shared<BufferReader>(buffer)));
  ASSERT_OK(builder.properties(properties)->Build(&reader));

  // Read the whole file, one batch at a time.
  ASSERT_OK_AND_ASSIGN(auto rb_reader, reader->GetRecordBatchReader({0, 1}));
  std::shared_ptr<::arrow::RecordBatch> actual_batch, expected_batch;
  ::arrow::TableBatchReader table_reader(*table);
  table_reader.set_chunksize(batch_size);

  for (int i = 0; i < 10; ++i) {
    ASSERT_OK(rb_reader->ReadNext(&actual_batch));
    ASSERT_OK(table_reader.ReadNext(&expected_batch));
    ASSERT_NO_FATAL_FAILURE(::arrow::AssertBatchesEqual(*expected_batch, *actual_batch));
  }

  ASSERT_OK(rb_reader->ReadNext(&actual_batch));
  ASSERT_EQ(nullptr, actual_batch);

  // ARROW-6005: Read just the second row group
  ASSERT_OK_AND_ASSIGN(rb_reader, reader->GetRecordBatchReader({1}));
  std::shared_ptr<Table> second_rowgroup = table->Slice(num_rows / 2);
  ::arrow::TableBatchReader second_table_reader(*second_rowgroup);
  second_table_reader.set_chunksize(batch_size);

  for (int i = 0; i < 5; ++i) {
    ASSERT_OK(rb_reader->ReadNext(&actual_batch));
    ASSERT_OK(second_table_reader.ReadNext(&expected_batch));
    ASSERT_NO_FATAL_FAILURE(::arrow::AssertBatchesEqual(*expected_batch, *actual_batch));
  }

  ASSERT_OK(rb_reader->ReadNext(&actual_batch));
  ASSERT_EQ(nullptr, actual_batch);
}

TEST(TestArrowReadWrite, GetRecordBatchReader) { TestGetRecordBatchReader(); }

// Same as the test above, but using non-coalesced reads.
TEST(TestArrowReadWrite, NoneCoalescedReads) {
  ArrowReaderProperties arrow_properties = default_arrow_reader_properties();
  arrow_properties.set_pre_buffer(false);
  arrow_properties.set_cache_options(::arrow::io::CacheOptions::Defaults());
  TestGetRecordBatchReader(arrow_properties);
}

// Use coalesced reads, and explicitly wait for I/O to complete.
TEST(TestArrowReadWrite, WaitCoalescedReads) {
  ArrowReaderProperties properties = default_arrow_reader_properties();
  const int num_rows = 10;
  const int num_columns = 5;

  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(MakeDoubleTable(num_columns, num_rows, 1, &table));

  std::shared_ptr<Buffer> buffer;
  ASSERT_NO_FATAL_FAILURE(
      WriteTableToBuffer(table, num_rows, default_arrow_writer_properties(), &buffer));

  std::unique_ptr<FileReader> reader;
  FileReaderBuilder builder;
  ASSERT_OK(builder.Open(std::make_shared<BufferReader>(buffer)));
  ASSERT_OK(builder.properties(properties)->Build(&reader));
  // Pre-buffer data and wait for I/O to complete.
  reader->parquet_reader()->PreBuffer({0}, {0, 1, 2, 3, 4}, ::arrow::io::IOContext(),
                                      ::arrow::io::CacheOptions::Defaults());
  ASSERT_OK(reader->parquet_reader()->WhenBuffered({0}, {0, 1, 2, 3, 4}).status());

  ASSERT_OK_AND_ASSIGN(auto rb_reader,
                       reader->GetRecordBatchReader({0}, {0, 1, 2, 3, 4}));

  std::shared_ptr<::arrow::RecordBatch> actual_batch;
  ASSERT_OK(rb_reader->ReadNext(&actual_batch));

  ASSERT_NE(actual_batch, nullptr);
  ASSERT_EQ(actual_batch->num_columns(), num_columns);
  ASSERT_EQ(actual_batch->num_rows(), num_rows);
}

// Use coalesced reads and non-coalesced reads for different column chunks.
TEST(TestArrowReadWrite, CoalescedReadsAndNonCoalescedReads) {
  constexpr int num_columns = 5;
  constexpr int num_rows = 128;

  std::shared_ptr<Table> expected;
  ASSERT_NO_FATAL_FAILURE(
      MakeDoubleTable(num_columns, num_rows, /*nchunks=*/1, &expected));

  std::shared_ptr<Buffer> buffer;
  ASSERT_NO_FATAL_FAILURE(WriteTableToBuffer(expected, num_rows / 2,
                                             default_arrow_writer_properties(), &buffer));

  ASSERT_OK_AND_ASSIGN(auto reader, OpenFile(std::make_shared<BufferReader>(buffer),
                                             ::arrow::default_memory_pool()));

  ASSERT_EQ(2, reader->num_row_groups());

  // Pre-buffer column 0 and column 3 in the 2nd row group.
  const std::vector<int> row_groups = {1};
  const std::vector<int> column_indices = {0, 3};
  reader->parquet_reader()->PreBuffer(row_groups, column_indices,
                                      ::arrow::io::IOContext(),
                                      ::arrow::io::CacheOptions::Defaults());
  ASSERT_OK(reader->parquet_reader()->WhenBuffered(row_groups, column_indices).status());

  ASSERT_OK_AND_ASSIGN(auto actual, ReadTableManually(reader.get()));

  AssertTablesEqual(*actual, *expected, /*same_chunk_layout=*/false);
}

TEST(TestArrowReadWrite, GetRecordBatchReaderNoColumns) {
  ArrowReaderProperties properties = default_arrow_reader_properties();
  const int num_rows = 10;
  const int num_columns = 20;

  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(MakeDoubleTable(num_columns, num_rows, 1, &table));

  std::shared_ptr<Buffer> buffer;
  ASSERT_NO_FATAL_FAILURE(
      WriteTableToBuffer(table, num_rows, default_arrow_writer_properties(), &buffer));

  std::unique_ptr<FileReader> reader;
  FileReaderBuilder builder;
  ASSERT_OK(builder.Open(std::make_shared<BufferReader>(buffer)));
  ASSERT_OK(builder.properties(properties)->Build(&reader));

  ASSERT_OK_AND_ASSIGN(auto rb_reader, reader->GetRecordBatchReader(std::vector<int>{0},
                                                                    std::vector<int>{}));

  std::shared_ptr<::arrow::RecordBatch> actual_batch;
  ASSERT_OK(rb_reader->ReadNext(&actual_batch));

  ASSERT_NE(actual_batch, nullptr);
  ASSERT_EQ(actual_batch->num_columns(), 0);
  ASSERT_EQ(actual_batch->num_rows(), num_rows);
}

// GH-39808: bytes cached by PreBuffer() for a decoded row group must be
// releasable, else Dataset.to_batches accumulates memory over the reader's life.
TEST(TestArrowReadWrite, EvictPreBufferedDataBefore) {
  ArrowReaderProperties properties = default_arrow_reader_properties();
  // Control pre-buffering explicitly so row-group reads preserve the cache.
  properties.set_pre_buffer(false);
  const int num_rows = 1024;
  const int row_group_size = 256;
  const int num_columns = 3;
  const std::vector<int> row_groups = {0, 1, 2, 3};
  const std::vector<int> column_indices = {0, 1, 2};

  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(MakeDoubleTable(num_columns, num_rows, 1, &table));

  std::shared_ptr<Buffer> buffer;
  ASSERT_NO_FATAL_FAILURE(WriteTableToBuffer(table, row_group_size,
                                             default_arrow_writer_properties(), &buffer));

  std::unique_ptr<FileReader> reader;
  FileReaderBuilder builder;
  ASSERT_OK(builder.Open(std::make_shared<BufferReader>(buffer)));
  ASSERT_OK(builder.properties(properties)->Build(&reader));
  ASSERT_EQ(reader->num_row_groups(), static_cast<int>(row_groups.size()));

  auto options = ::arrow::io::CacheOptions::LazyDefaults();
  options.hole_size_limit = 0;
  options.range_size_limit = 1;
  reader->parquet_reader()->PreBuffer(row_groups, column_indices,
                                      ::arrow::io::IOContext(), options);
  ASSERT_OK(reader->parquet_reader()->WhenBuffered(row_groups, column_indices).status());

  std::shared_ptr<Table> rg_table;
  ASSERT_OK(reader->ReadRowGroup(/*i=*/0, column_indices, &rg_table));
  AssertTablesEqual(*table->Slice(0, row_group_size), *rg_table,
                    /*same_chunk_layout=*/false);
  ASSERT_OK(reader->parquet_reader()->WhenBuffered(row_groups, column_indices).status());

  const int64_t rg1_min =
      reader->parquet_reader()->metadata()->RowGroup(1)->file_offset();

  reader->parquet_reader()->EvictPreBufferedDataBefore(rg1_min);
  ASSERT_RAISES(Invalid,
                reader->parquet_reader()->WhenBuffered({0}, column_indices).status());
  ASSERT_OK(reader->parquet_reader()->WhenBuffered({1, 2, 3}, column_indices).status());
  ASSERT_OK(reader->ReadRowGroup(/*i=*/1, column_indices, &rg_table));
  AssertTablesEqual(*table->Slice(row_group_size, row_group_size), *rg_table,
                    /*same_chunk_layout=*/false);

  reader->parquet_reader()->EvictPreBufferedDataBefore(
      std::numeric_limits<int64_t>::max());
  ASSERT_RAISES(Invalid,
                reader->parquet_reader()->WhenBuffered({1}, column_indices).status());
  std::shared_ptr<ChunkedArray> reread_column;
  ASSERT_OK(reader->RowGroup(1)->Column(0)->Read(&reread_column));
  ::arrow::AssertChunkedEquivalent(
      *table->column(0)->Slice(row_group_size, row_group_size), *reread_column);

  // Re-evicting the same window frees nothing more.
  reader->parquet_reader()->EvictPreBufferedDataBefore(rg1_min);

  // A reader that never called PreBuffer is a no-op.
  std::unique_ptr<FileReader> no_prebuffer_reader;
  FileReaderBuilder no_prebuffer_builder;
  ASSERT_OK(no_prebuffer_builder.Open(std::make_shared<BufferReader>(buffer)));
  ASSERT_OK(no_prebuffer_builder.Build(&no_prebuffer_reader));
  no_prebuffer_reader->parquet_reader()->EvictPreBufferedDataBefore(rg1_min);
}

// GH-39808: with coalescing a single cache entry can span adjacent row groups.
// Offset-based eviction frees such an entry once end_offset passes its end.
TEST(TestArrowReadWrite, EvictPreBufferedDataBeforeReleasesCrossRowGroupEntry) {
  ArrowReaderProperties properties = default_arrow_reader_properties();
  properties.set_pre_buffer(true);
  const int num_rows = 1024;
  const int row_group_size = 256;  // 4 row groups
  const int num_columns = 2;
  const std::vector<int> row_groups = {0, 1, 2, 3};
  const std::vector<int> column_indices = {0, 1};

  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(MakeDoubleTable(num_columns, num_rows, 1, &table));

  std::shared_ptr<Buffer> buffer;
  ASSERT_NO_FATAL_FAILURE(WriteTableToBuffer(table, row_group_size,
                                             default_arrow_writer_properties(), &buffer));

  std::unique_ptr<FileReader> reader;
  FileReaderBuilder builder;
  ASSERT_OK(builder.Open(std::make_shared<BufferReader>(buffer)));
  ASSERT_OK(builder.properties(properties)->Build(&reader));

  // Huge limits coalesce every column chunk of every row group into ONE entry
  // spanning all row-group boundaries.
  ::arrow::io::CacheOptions options = ::arrow::io::CacheOptions::LazyDefaults();
  options.hole_size_limit = static_cast<int64_t>(buffer->size());
  options.range_size_limit = static_cast<int64_t>(buffer->size()) + 1;
  reader->parquet_reader()->PreBuffer(row_groups, column_indices,
                                      ::arrow::io::IOContext(), options);
  ASSERT_OK(reader->parquet_reader()->WhenBuffered(row_groups, column_indices).status());

  // Any offset short of the spanning entry's end frees nothing.
  ASSERT_OK_AND_ASSIGN(auto rg3_ranges,
                       reader->parquet_reader()->GetReadRanges({3}, column_indices));
  int64_t rg3_min = std::numeric_limits<int64_t>::max();
  for (const auto& r : rg3_ranges) rg3_min = std::min(rg3_min, r.offset);
  reader->parquet_reader()->EvictPreBufferedDataBefore(rg3_min);
  ASSERT_OK(reader->parquet_reader()->WhenBuffered(row_groups, column_indices).status());

  // An offset past the whole file frees the spanning entry.
  reader->parquet_reader()->EvictPreBufferedDataBefore(
      static_cast<int64_t>(buffer->size()));
  ASSERT_RAISES(
      Invalid,
      reader->parquet_reader()->WhenBuffered(row_groups, column_indices).status());
}

TEST(TestArrowReadWrite, GetRecordBatchGeneratorReleasesPreBufferedRowGroups) {
  ArrowReaderProperties properties = default_arrow_reader_properties();
  properties.set_pre_buffer(true);
  properties.set_batch_size(256);

  const int num_rows = 1024;
  const int row_group_size = 256;
  const int num_columns = 2;

  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(MakeDoubleTable(num_columns, num_rows, 1, &table));

  std::shared_ptr<Buffer> buffer;
  ASSERT_NO_FATAL_FAILURE(WriteTableToBuffer(table, row_group_size,
                                             default_arrow_writer_properties(), &buffer));

  // General FileReaders retain their cache because callers may create another
  // generator for the same row group.
  ASSERT_FALSE(properties.auto_evict_read_cache());
  std::shared_ptr<FileReader> retaining_reader;
  {
    std::unique_ptr<FileReader> unique_reader;
    FileReaderBuilder builder;
    ASSERT_OK(builder.Open(std::make_shared<BufferReader>(buffer)));
    ASSERT_OK(builder.properties(properties)->Build(&unique_reader));
    retaining_reader = std::move(unique_reader);
  }
  ASSERT_OK_AND_ASSIGN(
      auto retaining_generator,
      retaining_reader->GetRecordBatchGenerator(retaining_reader, {0}, {0}));
  auto retained_fut = retaining_generator();
  ASSERT_OK_AND_ASSIGN(auto retained_batch, retained_fut.result());
  ASSERT_NE(retained_batch, nullptr);
  auto retained_end_fut = retaining_generator();
  ASSERT_OK_AND_ASSIGN(auto retained_end, retained_end_fut.result());
  ASSERT_EQ(retained_end, nullptr);
  ASSERT_OK(retaining_reader->parquet_reader()->WhenBuffered({0}, {0}).status());

  properties.set_auto_evict_read_cache(true);
  properties.set_batch_size(row_group_size / 2);
  auto options = ::arrow::io::CacheOptions::Defaults();
  options.hole_size_limit = 0;
  options.range_size_limit = 1;
  properties.set_cache_options(options);

  struct EvictionCase {
    std::vector<int> row_groups;
    int64_t rows_to_readahead;
    // After each delivered row group, the first row group that is still cached.
    std::vector<int> first_cached;
  };
  const std::vector<EvictionCase> cases = {
      {{0, 1, 2, 3}, 2 * row_group_size, {1, 2, 3, 4}},
      // Row group 1 is read last, so it must outlive row groups 0 and 3.
      {{2, 0, 3, 1}, 0, {0, 1, 1, 4}},
  };
  for (const auto& [row_groups, rows_to_readahead, first_cached] : cases) {
    ARROW_SCOPED_TRACE("row_groups = ", ::testing::PrintToString(row_groups));
    std::shared_ptr<FileReader> reader;
    {
      std::unique_ptr<FileReader> unique_reader;
      FileReaderBuilder builder;
      ASSERT_OK(builder.Open(std::make_shared<BufferReader>(buffer)));
      ASSERT_OK(builder.properties(properties)->Build(&unique_reader));
      reader = std::move(unique_reader);
    }
    ASSERT_EQ(reader->num_row_groups(), num_rows / row_group_size);

    ASSERT_OK_AND_ASSIGN(
        auto batch_generator,
        reader->GetRecordBatchGenerator(reader, row_groups, {0, 1},
                                        /*cpu_executor=*/nullptr, rows_to_readahead));
    std::vector<std::shared_ptr<::arrow::RecordBatch>> batches;
    for (int i = 0; i < 2 * reader->num_row_groups(); ++i) {
      auto fut = batch_generator();
      ASSERT_OK_AND_ASSIGN(auto batch, fut.result());
      ASSERT_NE(batch, nullptr);
      ASSERT_EQ(batch->num_rows(), row_group_size / 2);
      batches.push_back(std::move(batch));
      // Inspect before the queued batch can advance to the next row group.
      if (i % 2 == 0) {
        for (int row_group = 0; row_group < reader->num_row_groups(); ++row_group) {
          for (int column : {0, 1}) {
            auto status =
                reader->parquet_reader()->WhenBuffered({row_group}, {column}).status();
            if (row_group < first_cached[i / 2]) {
              ASSERT_RAISES(Invalid, status);
            } else {
              ASSERT_OK(status);
            }
          }
        }
      }
    }
    // Generator is drained.
    auto fut_end = batch_generator();
    ASSERT_OK_AND_ASSIGN(auto end_batch, fut_end.result());
    ASSERT_EQ(end_batch, nullptr);

    std::vector<std::shared_ptr<Table>> expected_tables;
    for (int row_group : row_groups) {
      expected_tables.push_back(table->Slice(row_group * row_group_size, row_group_size));
    }
    ASSERT_OK_AND_ASSIGN(auto expected, ::arrow::ConcatenateTables(expected_tables));
    ASSERT_OK_AND_ASSIGN(
        auto actual, ::arrow::Table::FromRecordBatches(batches[0]->schema(), batches));
    AssertTablesEqual(*expected, *actual, /*same_chunk_layout=*/false);
  }
}

TEST(TestArrowReadWrite, GetRecordBatchGenerator) {
  ArrowReaderProperties properties = default_arrow_reader_properties();
  const int num_rows = 1024;
  const int row_group_size = 512;
  const int num_columns = 2;

  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(MakeDoubleTable(num_columns, num_rows, 1, &table));

  std::shared_ptr<Buffer> buffer;
  ASSERT_NO_FATAL_FAILURE(WriteTableToBuffer(table, row_group_size,
                                             default_arrow_writer_properties(), &buffer));

  std::shared_ptr<FileReader> reader;
  {
    std::unique_ptr<FileReader> unique_reader;
    FileReaderBuilder builder;
    ASSERT_OK(builder.Open(std::make_shared<BufferReader>(buffer)));
    ASSERT_OK(builder.properties(properties)->Build(&unique_reader));
    reader = std::move(unique_reader);
  }

  auto check_batches = [](const std::shared_ptr<::arrow::RecordBatch>& batch,
                          int num_columns, int num_rows) {
    ASSERT_NE(batch, nullptr);
    ASSERT_EQ(batch->num_columns(), num_columns);
    ASSERT_EQ(batch->num_rows(), num_rows);
  };
  {
    ASSERT_OK_AND_ASSIGN(auto batch_generator,
                         reader->GetRecordBatchGenerator(reader, {0, 1}, {0, 1}));
    auto fut1 = batch_generator();
    auto fut2 = batch_generator();
    auto fut3 = batch_generator();
    ASSERT_OK_AND_ASSIGN(auto batch1, fut1.result());
    ASSERT_OK_AND_ASSIGN(auto batch2, fut2.result());
    ASSERT_OK_AND_ASSIGN(auto batch3, fut3.result());
    ASSERT_EQ(batch3, nullptr);
    check_batches(batch1, num_columns, row_group_size);
    check_batches(batch2, num_columns, row_group_size);
    ASSERT_OK_AND_ASSIGN(auto actual, ::arrow::Table::FromRecordBatches(
                                          batch1->schema(), {batch1, batch2}));
    AssertTablesEqual(*table, *actual, /*same_chunk_layout=*/false);
  }
  {
    // No columns case
    ASSERT_OK_AND_ASSIGN(auto batch_generator,
                         reader->GetRecordBatchGenerator(reader, {0, 1}, {}));
    auto fut1 = batch_generator();
    auto fut2 = batch_generator();
    auto fut3 = batch_generator();
    ASSERT_OK_AND_ASSIGN(auto batch1, fut1.result());
    ASSERT_OK_AND_ASSIGN(auto batch2, fut2.result());
    ASSERT_OK_AND_ASSIGN(auto batch3, fut3.result());
    ASSERT_EQ(batch3, nullptr);
    check_batches(batch1, 0, row_group_size);
    check_batches(batch2, 0, row_group_size);
  }
}

TEST(TestArrowReadWrite, ScanContents) {
  const int num_columns = 20;
  const int num_rows = 1000;

  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(MakeDoubleTable(num_columns, num_rows, 1, &table));

  std::shared_ptr<Buffer> buffer;
  ASSERT_NO_FATAL_FAILURE(WriteTableToBuffer(table, num_rows / 2,
                                             default_arrow_writer_properties(), &buffer));

  ASSERT_OK_AND_ASSIGN(auto reader, OpenFile(std::make_shared<BufferReader>(buffer),
                                             ::arrow::default_memory_pool()));

  int64_t num_rows_returned = 0;
  ASSERT_OK_NO_THROW(reader->ScanContents({}, 256, &num_rows_returned));
  ASSERT_EQ(num_rows, num_rows_returned);

  ASSERT_OK_NO_THROW(reader->ScanContents({0, 1, 2}, 256, &num_rows_returned));
  ASSERT_EQ(num_rows, num_rows_returned);
}

TEST(TestArrowReadWrite, ReadColumnSubset) {
  const int num_columns = 20;
  const int num_rows = 1000;
  const bool use_threads = true;

  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(MakeDoubleTable(num_columns, num_rows, 1, &table));

  std::shared_ptr<Table> result;
  std::vector<int> column_subset = {0, 4, 8, 10};
  ASSERT_NO_FATAL_FAILURE(
      DoSimpleRoundtrip(table, use_threads, table->num_rows(), column_subset, &result));

  std::vector<std::shared_ptr<::arrow::ChunkedArray>> ex_columns;
  std::vector<std::shared_ptr<::arrow::Field>> ex_fields;
  for (int i : column_subset) {
    ex_columns.push_back(table->column(i));
    ex_fields.push_back(table->field(i));
  }

  auto ex_schema = ::arrow::schema(ex_fields);
  auto expected = Table::Make(ex_schema, ex_columns);
  ASSERT_NO_FATAL_FAILURE(::arrow::AssertTablesEqual(*expected, *result));
}

TEST(TestArrowReadWrite, ReadCoalescedColumnSubset) {
  const int num_columns = 20;
  const int num_rows = 1000;

  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(MakeDoubleTable(num_columns, num_rows, 1, &table));
  std::shared_ptr<Buffer> buffer;
  ASSERT_NO_FATAL_FAILURE(WriteTableToBuffer(table, num_rows / 2,
                                             default_arrow_writer_properties(), &buffer));

  std::unique_ptr<FileReader> reader;
  FileReaderBuilder builder;
  ReaderProperties properties = default_reader_properties();
  ArrowReaderProperties arrow_properties = default_arrow_reader_properties();
  arrow_properties.set_pre_buffer(true);
  ASSERT_OK(builder.Open(std::make_shared<BufferReader>(buffer), properties));
  ASSERT_OK(builder.properties(arrow_properties)->Build(&reader));
  reader->set_use_threads(true);

  // Test multiple subsets to ensure we can read from the file multiple times
  std::vector<std::vector<int>> column_subsets = {
      {0, 4, 8, 10}, {0, 1, 2, 3}, {5, 17, 18, 19}};

  for (std::vector<int>& column_subset : column_subsets) {
    ASSERT_OK_AND_ASSIGN(auto result, reader->ReadTable(column_subset));

    std::vector<std::shared_ptr<::arrow::ChunkedArray>> ex_columns;
    std::vector<std::shared_ptr<::arrow::Field>> ex_fields;
    for (int i : column_subset) {
      ex_columns.push_back(table->column(i));
      ex_fields.push_back(table->field(i));
    }

    auto ex_schema = ::arrow::schema(ex_fields);
    auto expected = Table::Make(ex_schema, ex_columns);
    ASSERT_NO_FATAL_FAILURE(::arrow::AssertTablesEqual(*expected, *result));
  }
}

TEST(TestArrowReadWrite, CloseReleasesPreBufferedData) {
  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(MakeDoubleTable(1, 100, 1, &table));
  std::shared_ptr<Buffer> buffer;
  ASSERT_NO_FATAL_FAILURE(
      WriteTableToBuffer(table, 100, default_arrow_writer_properties(), &buffer));

  FileReaderBuilder builder;
  ASSERT_OK(builder.Open(std::make_shared<BufferReader>(buffer)));
  ArrowReaderProperties properties;
  properties.set_pre_buffer(true);
  std::unique_ptr<FileReader> reader;
  ASSERT_OK(builder.properties(properties)->Build(&reader));
  const auto use_count = buffer.use_count();

  // Pre-buffered data refers to the buffer because BufferReader is zero-copy.
  ASSERT_OK(reader->ReadTable());
  ASSERT_GT(buffer.use_count(), use_count);
  reader->parquet_reader()->Close();
  ASSERT_EQ(use_count, buffer.use_count());
}

TEST(TestArrowReadWrite, ListLargeRecords) {
  // PARQUET-1308: This test passed on Linux when num_rows was smaller
  const int num_rows = 2000;
  const int row_group_size = 100;

  std::shared_ptr<Array> list_array;
  std::shared_ptr<DataType> list_type;

  MakeSimpleListArray(num_rows, 20, "item", &list_type, &list_array);

  auto schema = ::arrow::schema({::arrow::field("a", list_type)});

  std::shared_ptr<Table> table = Table::Make(schema, {list_array});

  std::shared_ptr<Buffer> buffer;
  ASSERT_NO_FATAL_FAILURE(WriteTableToBuffer(table, row_group_size,
                                             default_arrow_writer_properties(), &buffer));

  ASSERT_OK_AND_ASSIGN(auto reader, OpenFile(std::make_shared<BufferReader>(buffer),
                                             ::arrow::default_memory_pool()));

  // Read everything
  ASSERT_OK_AND_ASSIGN(auto result, reader->ReadTable());
  ASSERT_NO_FATAL_FAILURE(::arrow::AssertTablesEqual(*table, *result));

  // Read 1 record at a time
  ASSERT_OK_AND_ASSIGN(reader, OpenFile(std::make_shared<BufferReader>(buffer),
                                        ::arrow::default_memory_pool()));

  std::unique_ptr<ColumnReader> col_reader;
  ASSERT_OK(reader->GetColumn(0, &col_reader));

  std::vector<std::shared_ptr<Array>> pieces;
  for (int i = 0; i < num_rows; ++i) {
    std::shared_ptr<ChunkedArray> chunked_piece;
    ASSERT_OK(col_reader->NextBatch(1, &chunked_piece));
    ASSERT_EQ(1, chunked_piece->length());
    ASSERT_EQ(1, chunked_piece->num_chunks());
    pieces.push_back(chunked_piece->chunk(0));
  }
  auto chunked = std::make_shared<::arrow::ChunkedArray>(pieces);
  auto chunked_table = Table::Make(table->schema(), {chunked});

  ASSERT_TRUE(table->Equals(*chunked_table));
}

typedef std::function<void(int, std::shared_ptr<DataType>*, std::shared_ptr<Array>*)>
    ArrayFactory;

template <typename ArrowType>
struct GenerateArrayFunctor {
  explicit GenerateArrayFunctor(double pct_null = 0.1) : pct_null(pct_null) {}

  void operator()(int length, std::shared_ptr<DataType>* type,
                  std::shared_ptr<Array>* array) {
    using T = typename ArrowType::c_type;

    // TODO(wesm): generate things other than integers
    std::vector<T> draws;
    randint(length, 0, 100, &draws);

    std::vector<bool> is_valid;
    random_is_valid(length, this->pct_null, &is_valid);

    *type = ::arrow::TypeTraits<ArrowType>::type_singleton();
    ::arrow::ArrayFromVector<ArrowType, T>(*type, is_valid, draws, array);
  }

  double pct_null;
};

typedef std::function<void(int, std::shared_ptr<DataType>*, std::shared_ptr<Array>*)>
    ArrayFactory;

auto GenerateInt32 = [](int length, std::shared_ptr<DataType>* type,
                        std::shared_ptr<Array>* array) {
  GenerateArrayFunctor<::arrow::Int32Type> func;
  func(length, type, array);
};

auto GenerateList = [](int length, std::shared_ptr<DataType>* type,
                       std::shared_ptr<Array>* array) {
  MakeSimpleListArray(length, 100, "element", type, array);
};

std::shared_ptr<Table> InvalidTable() {
  auto type = ::arrow::int8();
  auto field = ::arrow::field("a", type);
  auto schema = ::arrow::schema({field, field});

  // Invalid due to array size not matching
  auto array1 = ArrayFromJSON(type, "[1, 2]");
  auto array2 = ArrayFromJSON(type, "[1]");
  return Table::Make(schema, {array1, array2});
}

TEST(TestArrowReadWrite, InvalidTable) {
  // ARROW-4774: Shouldn't segfault on writing an invalid table.
  auto sink = CreateOutputStream();
  auto invalid_table = InvalidTable();

  ASSERT_RAISES(Invalid, WriteTable(*invalid_table, ::arrow::default_memory_pool(),
                                    CreateOutputStream(), 1, default_writer_properties(),
                                    default_arrow_writer_properties()));
}

TEST(TestArrowReadWrite, TableWithChunkedColumns) {
  std::vector<ArrayFactory> functions = {GenerateInt32, GenerateList};

  std::vector<int> chunk_sizes = {2, 4, 10, 2};
  const int64_t total_length = 18;

  for (const auto& datagen_func : functions) {
    ::arrow::ArrayVector arrays;
    std::shared_ptr<Array> arr;
    std::shared_ptr<DataType> type;
    datagen_func(total_length, &type, &arr);

    int64_t offset = 0;
    for (int chunk_size : chunk_sizes) {
      arrays.push_back(arr->Slice(offset, chunk_size));
      offset += chunk_size;
    }

    auto field = ::arrow::field("fname", type);
    auto schema = ::arrow::schema({field});
    auto table = Table::Make(schema, {std::make_shared<ChunkedArray>(arrays)});

    ASSERT_NO_FATAL_FAILURE(CheckSimpleRoundtrip(table, 2));
    ASSERT_NO_FATAL_FAILURE(CheckSimpleRoundtrip(table, 3));
    ASSERT_NO_FATAL_FAILURE(CheckSimpleRoundtrip(table, 10));
  }
}

TEST(TestArrowReadWrite, ManySmallLists) {
  // ARROW-11607: The actual scenario this forces is no data reads for
  // a first batch, and then a single element read for the second batch.

  // Constructs
  std::shared_ptr<::arrow::Int32Builder> value_builder =
      std::make_shared<::arrow::Int32Builder>();
  constexpr int64_t kNullCount = 6;
  auto type = ::arrow::list(::arrow::int32());
  std::vector<std::shared_ptr<Array>> arrays(1);
  arrays[0] = ArrayFromJSON(type, R"([null, null, null, null, null, null, [1]])");

  auto field = ::arrow::field("fname", type);
  auto schema = ::arrow::schema({field});
  auto table = Table::Make(schema, {std::make_shared<ChunkedArray>(arrays)});
  ASSERT_EQ(table->num_rows(), kNullCount + 1);

  CheckSimpleRoundtrip(table, /*row_group_size=*/kNullCount,
                       default_arrow_writer_properties());
}

static void AssertNoEmptyDataPages(const std::shared_ptr<Buffer>& buffer) {
  auto file_reader = ParquetFileReader::Open(std::make_shared<BufferReader>(buffer),
                                             default_reader_properties());
  for (int rg = 0; rg < file_reader->metadata()->num_row_groups(); ++rg) {
    auto row_group = file_reader->RowGroup(rg);
    for (int col = 0; col < row_group->metadata()->num_columns(); ++col) {
      auto page_reader = row_group->GetColumnPageReader(col);
      while (auto page = page_reader->NextPage()) {
        if (page->type() == PageType::DATA_PAGE ||
            page->type() == PageType::DATA_PAGE_V2) {
          auto data_page = std::static_pointer_cast<DataPage>(page);
          EXPECT_GT(data_page->num_values(), 0);
        }
      }
    }
  }
}

TEST(TestArrowReadWrite, WriterDoesNotEmitEmptyDataPages) {
  // GH-54533: Ensure writer never emits data pages with zero values when writing
  // repeated types with small data page sizes.
  auto list_type = ::arrow::list(::arrow::boolean());
  auto array = ArrayFromJSON(list_type, "[[true]]");
  auto field = ::arrow::field("c0", list_type);
  auto schema = ::arrow::schema({field});
  auto table = Table::Make(schema, {std::make_shared<ChunkedArray>(array)});

  auto writer_props = WriterProperties::Builder()
                          .data_pagesize(64)
                          ->data_page_version(ParquetDataPageVersion::V2)
                          ->build();

  auto sink = CreateOutputStream();
  ASSERT_OK_NO_THROW(WriteTable(*table, ::arrow::default_memory_pool(), sink,
                                table->num_rows(), writer_props,
                                default_arrow_writer_properties()));
  ASSERT_OK_AND_ASSIGN(auto buffer, sink->Finish());

  AssertNoEmptyDataPages(buffer);
}

TEST(TestArrowReadWrite, SingleRowRepeatedSmallPageSize) {
  // GH-54533: When writing a repeated column with a single row / small page size,
  // the writer must not emit an empty leading data page, and the reader must
  // handle data pages without prematurely terminating the column chunk.
  auto list_type = ::arrow::list(::arrow::boolean());
  auto array = ArrayFromJSON(list_type, "[[true]]");
  auto field = ::arrow::field("c0", list_type);
  auto schema = ::arrow::schema({field});
  auto table = Table::Make(schema, {std::make_shared<ChunkedArray>(array)});

  auto writer_props = WriterProperties::Builder()
                          .data_pagesize(64)
                          ->data_page_version(ParquetDataPageVersion::V2)
                          ->build();
  CheckConfiguredRoundtrip(table, table, writer_props);
}

TEST(TestArrowReadWrite, LastRowGroupSingleRowRepeatedSmallPageSize) {
  // GH-54533: Last row group holding a single repeated record.
  auto list_type = ::arrow::list(::arrow::boolean());
  auto array = ArrayFromJSON(list_type, "[[true], [false], [true]]");
  auto field = ::arrow::field("c0", list_type);
  auto schema = ::arrow::schema({field});
  auto table = Table::Make(schema, {std::make_shared<ChunkedArray>(array)});

  auto writer_props = WriterProperties::Builder()
                          .data_pagesize(64)
                          ->data_page_version(ParquetDataPageVersion::V2)
                          ->build();
  std::shared_ptr<Table> actual_table;
  DoRoundtrip(table, /*row_group_size=*/2, &actual_table, writer_props);
  ::arrow::AssertTablesEqual(*table, *actual_table);
}

TEST(TestArrowReadWrite, ListDictionarySmallPageSize) {
  // GH-54533: Dictionary encoding with very small data page size.
  auto list_type = ::arrow::list(::arrow::int32());
  auto array = ArrayFromJSON(list_type, "[[1], [2], [3]]");
  auto field = ::arrow::field("c0", list_type);
  auto schema = ::arrow::schema({field});
  auto table = Table::Make(schema, {std::make_shared<ChunkedArray>(array)});

  auto writer_props = WriterProperties::Builder().data_pagesize(4)->build();
  std::shared_ptr<Table> actual_table;
  DoRoundtrip(table, /*row_group_size=*/2, &actual_table, writer_props);
  ::arrow::AssertTablesEqual(*table, *actual_table);
}

TEST(TestArrowReadWrite, MultiColumnRepeatedSmallPageSize) {
  // GH-54533: Two columns where one is repeated and page size is small.
  auto list_type = ::arrow::list(::arrow::boolean());
  auto f0 = ::arrow::field("id", ::arrow::int64());
  auto f1 = ::arrow::field("c0", list_type);
  auto schema = ::arrow::schema({f0, f1});

  auto a0 = ArrayFromJSON(::arrow::int64(), "[1]");
  auto a1 = ArrayFromJSON(list_type, "[[true]]");
  auto table = Table::Make(
      schema, {std::make_shared<ChunkedArray>(a0), std::make_shared<ChunkedArray>(a1)});

  auto writer_props = WriterProperties::Builder()
                          .data_pagesize(64)
                          ->data_page_version(ParquetDataPageVersion::V2)
                          ->build();
  CheckConfiguredRoundtrip(table, table, writer_props);
}

TEST(TestArrowReadWrite, ReadEmptyDataPages) {
  // GH-54533: Data pages without values (num_values == 0) must be skipped rather
  // than terminating the column chunk; both V1 and V2 fixtures start with an
  // empty page and include another in the middle.
  auto schema =
      ::arrow::schema({::arrow::field("int64", ::arrow::int64(), /*nullable=*/false)});
  auto array = ArrayFromJSON(::arrow::int64(), "[1, 2, 3]");
  auto expected = Table::Make(schema, {std::make_shared<ChunkedArray>(array)});

  for (const char* filename :
       {"empty_data_pages_v1.parquet", "empty_data_pages_v2.parquet"}) {
    ARROW_SCOPED_TRACE("filename = ", filename);
    ASSERT_OK_AND_ASSIGN(auto reader,
                         FileReader::Make(::arrow::default_memory_pool(),
                                          ParquetFileReader::OpenFile(
                                              test::get_data_file(filename), false)));
    ASSERT_OK_AND_ASSIGN(auto actual, reader->ReadTable());
    ASSERT_OK(actual->ValidateFull());
    ::arrow::AssertTablesEqual(*expected, *actual, /*same_chunk_layout=*/false);
  }
}

TEST(TestArrowReadWrite, TableWithDuplicateColumns) {
  // See ARROW-1974
  using ::arrow::ArrayFromVector;

  auto f0 = field("duplicate", ::arrow::int8());
  auto f1 = field("duplicate", ::arrow::int16());
  auto schema = ::arrow::schema({f0, f1});

  std::vector<int8_t> a0_values = {1, 2, 3};
  std::vector<int16_t> a1_values = {14, 15, 16};

  std::shared_ptr<Array> a0, a1;

  ArrayFromVector<::arrow::Int8Type, int8_t>(a0_values, &a0);
  ArrayFromVector<::arrow::Int16Type, int16_t>(a1_values, &a1);

  auto table = Table::Make(schema, {a0, a1});
  ASSERT_NO_FATAL_FAILURE(CheckSimpleRoundtrip(table, table->num_rows()));
}

TEST(ArrowReadWrite, EmptyStruct) {
  // ARROW-10928: empty struct type not supported
  {
    // Empty struct as only column
    auto fields = ::arrow::FieldVector{
        ::arrow::field("structs", ::arrow::struct_(::arrow::FieldVector{}))};
    auto schema = ::arrow::schema(fields);
    auto columns = ArrayVector{ArrayFromJSON(fields[0]->type(), "[null, {}]")};
    auto table = Table::Make(schema, columns);

    auto sink = CreateOutputStream();
    ASSERT_RAISES(
        NotImplemented,
        WriteTable(*table, ::arrow::default_memory_pool(), sink, /*chunk_size=*/1,
                   default_writer_properties(), default_arrow_writer_properties()));
  }
  {
    // Empty struct as nested column
    auto fields = ::arrow::FieldVector{::arrow::field(
        "structs", ::arrow::list(::arrow::struct_(::arrow::FieldVector{})))};
    auto schema = ::arrow::schema(fields);
    auto columns =
        ArrayVector{ArrayFromJSON(fields[0]->type(), "[null, [], [null, {}]]")};
    auto table = Table::Make(schema, columns);

    auto sink = CreateOutputStream();
    ASSERT_RAISES(
        NotImplemented,
        WriteTable(*table, ::arrow::default_memory_pool(), sink, /*chunk_size=*/1,
                   default_writer_properties(), default_arrow_writer_properties()));
  }
  {
    // Empty struct along other column
    auto fields = ::arrow::FieldVector{
        ::arrow::field("structs", ::arrow::struct_(::arrow::FieldVector{})),
        ::arrow::field("ints", ::arrow::int32())};
    auto schema = ::arrow::schema(fields);
    auto columns = ArrayVector{ArrayFromJSON(fields[0]->type(), "[null, {}]"),
                               ArrayFromJSON(fields[1]->type(), "[1, 2]")};
    auto table = Table::Make(schema, columns);

    auto sink = CreateOutputStream();
    ASSERT_RAISES(
        NotImplemented,
        WriteTable(*table, ::arrow::default_memory_pool(), sink, /*chunk_size=*/1,
                   default_writer_properties(), default_arrow_writer_properties()));
  }
}

TEST(ArrowReadWrite, SimpleStructRoundTrip) {
  auto links = field(
      "Links", ::arrow::struct_({field("Backward", ::arrow::int64(), /*nullable=*/true),
                                 field("Forward", ::arrow::int64(), /*nullable=*/true)}));

  auto links_id_array = ::arrow::ArrayFromJSON(links->type(),
                                               "[{\"Backward\": null, \"Forward\": 20}, "
                                               "{\"Backward\": 10, \"Forward\": 40}]");

  CheckSimpleRoundtrip(
      ::arrow::Table::Make(std::make_shared<::arrow::Schema>(
                               std::vector<std::shared_ptr<::arrow::Field>>{links}),
                           {links_id_array}),
      2);
}

TEST(ArrowReadWrite, SingleColumnNullableStruct) {
  auto links =
      field("Links",
            ::arrow::struct_({field("Backward", ::arrow::int64(), /*nullable=*/true)}));

  auto links_id_array = ::arrow::ArrayFromJSON(links->type(),
                                               "[null, "
                                               "{\"Backward\": 10}"
                                               "]");

  CheckSimpleRoundtrip(
      ::arrow::Table::Make(std::make_shared<::arrow::Schema>(
                               std::vector<std::shared_ptr<::arrow::Field>>{links}),
                           {links_id_array}),
      3);
}

TEST(ArrowReadWrite, NestedRequiredField) {
  auto int_field = ::arrow::field("int_array", ::arrow::int32(), /*nullable=*/false);
  auto int_array = ::arrow::ArrayFromJSON(int_field->type(), "[0, 1, 2, 3, 4, 5, 7, 8]");
  auto struct_field =
      ::arrow::field("root", ::arrow::struct_({int_field}), /*nullable=*/true);
  std::shared_ptr<Buffer> validity_bitmap;
  ASSERT_OK_AND_ASSIGN(validity_bitmap, ::arrow::AllocateBitmap(8));
  validity_bitmap->mutable_data()[0] = 0xCC;

  auto struct_data = ArrayData::Make(struct_field->type(), /*length=*/8,
                                     {validity_bitmap}, {int_array->data()});
  CheckSimpleRoundtrip(::arrow::Table::Make(::arrow::schema({struct_field}),
                                            {::arrow::MakeArray(struct_data)}),
                       /*row_group_size=*/8);
}

TEST(ArrowReadWrite, NestedRequiredFieldWithMaskedNulls) {
  // A required child null is valid when its parent is null.
  // Reuse the child's bitmap to construct this case explicitly.
  auto type =
      ::arrow::struct_({::arrow::field("inner", ::arrow::int32(), /*nullable=*/false)});
  auto inner = ::arrow::ArrayFromJSON(::arrow::int32(), "[42, 42, null, 42]");
  ASSERT_OK_AND_ASSIGN(auto array, ::arrow::StructArray::Make({inner}, type->fields(),
                                                              inner->null_bitmap()));
  ASSERT_EQ(array->null_count(), 1);
  ASSERT_EQ(array->field(0)->null_count(), 1);

  auto table = ::arrow::Table::Make(
      ::arrow::schema({::arrow::field("outer", type, /*nullable=*/true)}), {array});
  ASSERT_OK(table->ValidateFull());
  CheckSimpleRoundtrip(table, /*row_group_size=*/4);

  // Also test masked child nulls after null/empty lists in the same row group.
  // Null/empty lists add definition levels without corresponding child values.
  auto offsets = ::arrow::ArrayFromJSON(::arrow::int32(), "[null, 0, 0, 4]");
  ASSERT_OK_AND_ASSIGN(auto list_array, ::arrow::ListArray::FromArrays(*offsets, *array));
  auto list_type = list_array->type();
  auto list_table = ::arrow::Table::Make(
      ::arrow::schema({::arrow::field("outer", std::move(list_type))}),
      {std::move(list_array)});
  ASSERT_OK(list_table->ValidateFull());
  CheckSimpleRoundtrip(list_table, /*row_group_size=*/3);

  // Exposing the same child null under a valid parent must fail.
  ASSERT_OK_AND_ASSIGN(auto unmasked,
                       ::arrow::StructArray::Make({std::move(inner)}, type->fields()));
  auto invalid_table = ::arrow::Table::Make(table->schema(), {std::move(unmasked)});
  // Test partially null and all-null child arrays.
  for (const auto& invalid_slice : {invalid_table, invalid_table->Slice(2, 1)}) {
    ARROW_SCOPED_TRACE("num_rows = ", invalid_slice->num_rows());
    auto sink = CreateOutputStream();
    EXPECT_RAISES_WITH_MESSAGE_THAT(
        Invalid, ::testing::HasSubstr("is declared non-nullable but contains nulls"),
        WriteTable(*invalid_slice, ::arrow::default_memory_pool(), sink));
  }
}

TEST(ArrowReadWrite, Decimal) {
  using ::arrow::field;

  const char* json = R"(["1.0000", null, "-1.2345", "-1000.5678",
                         "-9999.9999", "9999.9999"])";

  for (auto type : {::arrow::decimal32(8, 4), ::arrow::decimal64(8, 4),
                    ::arrow::decimal128(8, 4), ::arrow::decimal256(8, 4)}) {
    auto array = ::arrow::ArrayFromJSON(type, json);
    auto table = ::arrow::Table::Make(::arrow::schema({field("root", type)}), {array});
    auto props_store_schema = ArrowWriterProperties::Builder().store_schema()->build();
    CheckSimpleRoundtrip(table, 2, props_store_schema);
  }
}

TEST(ArrowReadWrite, DecimalStats) {
  using ::arrow::Decimal128;
  using ::arrow::field;

  // Try various precisions to trigger encoding as different physical types:
  // - precision 8 should use INT32
  // - precision 18 should use INT64
  // - precision 35 should use FIXED_LEN_BYTE_ARRAY
  for (const int precision : {8, 18, 35}) {
    auto type = ::arrow::decimal128(precision, /*scale=*/0);

    const char* json =
        R"(["255", "128", null, "0", "1", "-127", "-128", "-129", "-255"])";
    auto array = ::arrow::ArrayFromJSON(type, json);
    auto table = ::arrow::Table::Make(::arrow::schema({field("root", type)}), {array});

    auto props = WriterProperties::Builder().enable_store_decimal_as_integer()->build();
    ASSERT_OK_AND_ASSIGN(auto buffer,
                         WriteTableToBuffer(table, /*row_group_size=*/100, props));
    ASSERT_OK_AND_ASSIGN(auto reader, OpenFile(std::make_shared<BufferReader>(buffer),
                                               ::arrow::default_memory_pool()));

    std::shared_ptr<Scalar> min, max;
    ReadSingleColumnFileStatistics(std::move(reader), &min, &max);

    std::shared_ptr<Scalar> expected_min, expected_max;
    ASSERT_OK_AND_ASSIGN(expected_min, array->GetScalar(array->length() - 1));
    ASSERT_OK_AND_ASSIGN(expected_max, array->GetScalar(0));
    ::arrow::AssertScalarsEqual(*expected_min, *min, /*verbose=*/true);
    ::arrow::AssertScalarsEqual(*expected_max, *max, /*verbose=*/true);
  }
}

TEST(ArrowReadWrite, NestedNullableField) {
  auto int_field = ::arrow::field("int_array", ::arrow::int32());
  auto int_array =
      ::arrow::ArrayFromJSON(int_field->type(), "[0, null, 2, null, 4, 5, null, 8]");
  auto struct_field =
      ::arrow::field("root", ::arrow::struct_({int_field}), /*nullable=*/true);
  std::shared_ptr<Buffer> validity_bitmap;
  ASSERT_OK_AND_ASSIGN(validity_bitmap, ::arrow::AllocateBitmap(8));
  validity_bitmap->mutable_data()[0] = 0xCC;

  auto struct_data = ArrayData::Make(struct_field->type(), /*length=*/8,
                                     {validity_bitmap}, {int_array->data()});
  CheckSimpleRoundtrip(::arrow::Table::Make(::arrow::schema({struct_field}),
                                            {::arrow::MakeArray(struct_data)}),
                       /*row_group_size=*/8);
}

TEST(TestArrowReadWrite, CanonicalNestedRoundTrip) {
  auto doc_id = field("DocId", ::arrow::int64(), /*nullable=*/false);
  auto links = field(
      "Links",
      ::arrow::struct_({field("Backward", list(::arrow::int64()), /*nullable=*/false),
                        field("Forward", list(::arrow::int64()), /*nullable=*/false)}));
  auto name_struct = field(
      "NameStruct",
      ::arrow::struct_(
          {field("Language",
                 ::arrow::list(field(
                     "lang_struct",
                     ::arrow::struct_({field("Code", ::arrow::utf8(), /*nullable=*/false),
                                       field("Country", ::arrow::utf8())})))),
           field("Url", ::arrow::utf8())}));
  auto name = field("Name", ::arrow::list(name_struct), /*nullable=*/false);
  auto schema = std::make_shared<::arrow::Schema>(
      std::vector<std::shared_ptr<::arrow::Field>>({doc_id, links, name}));

  auto doc_id_array = ::arrow::ArrayFromJSON(doc_id->type(), "[10, 20]");
  auto links_id_array =
      ::arrow::ArrayFromJSON(links->type(),
                             "[{\"Backward\":[], \"Forward\":[20, 40, 60]}, "
                             "{\"Backward\":[10, 30], \"Forward\":[80]}]");

  // Written without C++11 string literal because many editors don't have C++11
  // string literals implemented properly
  auto name_array = ::arrow::ArrayFromJSON(
      name->type(),
      "[[{\"Language\": [{\"Code\": \"en_us\", \"Country\":\"us\"},"
      "{\"Code\": \"en_us\", \"Country\": null}],"
      "\"Url\": \"http://A\"},"
      "{\"Url\": \"http://B\"},"
      "{\"Language\": [{\"Code\": \"en-gb\", \"Country\": \"gb\"}]}],"
      "[{\"Url\": \"http://C\"}]]");
  auto expected =
      ::arrow::Table::Make(schema, {doc_id_array, links_id_array, name_array});
  CheckSimpleRoundtrip(expected, 2);
}

TEST(ArrowReadWrite, ListOfStruct) {
  using ::arrow::field;

  auto type = ::arrow::list(::arrow::struct_(
      {field("a", ::arrow::int16(), /*nullable=*/false), field("b", ::arrow::utf8())}));

  const char* json = R"([
      [{"a": 4, "b": "foo"}, {"a": 5}, {"a": 6, "b": "bar"}],
      [null, {"a": 7}],
      null,
      []])";
  auto array = ::arrow::ArrayFromJSON(type, json);
  auto table = ::arrow::Table::Make(::arrow::schema({field("root", type)}), {array});
  CheckSimpleRoundtrip(table, 2);
}

TEST(ArrowReadWrite, ListOfStructOfList1) {
  using ::arrow::field;
  using ::arrow::list;
  using ::arrow::struct_;

  auto type = list(struct_({field("a", ::arrow::int16(), /*nullable=*/false),
                            field("b", list(::arrow::int64()))}));

  const char* json = R"([
      [{"a": 123, "b": [1, 2, null, 3]}, null],
      null,
      [],
      [{"a": 456}, {"a": 789, "b": []}, {"a": 876, "b": [4, 5, 6]}]])";
  auto array = ::arrow::ArrayFromJSON(type, json);
  auto table = ::arrow::Table::Make(::arrow::schema({field("root", type)}), {array});
  CheckSimpleRoundtrip(table, 2);
}

TEST(ArrowReadWrite, ListWithNoValues) {
  using ::arrow::Buffer;
  using ::arrow::field;

  auto type = list(field("item", ::arrow::int32(), /*nullable=*/false));
  auto array = ::arrow::ArrayFromJSON(type, "[null, []]");
  auto table = ::arrow::Table::Make(::arrow::schema({field("root", type)}), {array});
  auto props_store_schema = ArrowWriterProperties::Builder().store_schema()->build();
  CheckSimpleRoundtrip(table, 2, props_store_schema);
}

TEST(ArrowReadWrite, NestedDictionaryMultipleRowGroups) {
  // GH-45087: reading several row groups at once yields one chunk per row group
  // for a nested dictionary leaf, and the chunks have different dictionaries.
  using ::arrow::field;

  auto dict_type = ::arrow::dictionary(::arrow::int32(), ::arrow::utf8());
  for (const auto& type : {list(dict_type), ::arrow::large_list(dict_type)}) {
    ARROW_SCOPED_TRACE("type = ", type->ToString());
    auto array =
        ::arrow::ArrayFromJSON(type, R"([["a"], ["b", "a"], ["c", "a"], ["b"]])");
    auto table = ::arrow::Table::Make(::arrow::schema({field("root", type)}), {array});
    auto props_store_schema = ArrowWriterProperties::Builder().store_schema()->build();
    CheckSimpleRoundtrip(table, /*row_group_size=*/2, props_store_schema);
  }
}

TEST(ArrowReadWrite, NestedDictionaryDifferentDictionariesPerRowGroup) {
  using ::arrow::field;

  auto type = list(::arrow::dictionary(::arrow::int32(), ::arrow::utf8()));
  // One input chunk per row group, each with its own dictionary.
  auto chunk1 = ::arrow::ArrayFromJSON(type, R"([["a"], ["b", "a"]])");
  auto chunk2 = ::arrow::ArrayFromJSON(type, R"([["c", "a"], ["b"]])");
  auto schema = ::arrow::schema({field("root", type)});
  auto input = Table::Make(
      schema, {std::make_shared<::arrow::ChunkedArray>(ArrayVector{chunk1, chunk2})});

  auto props_store_schema = ArrowWriterProperties::Builder().store_schema()->build();
  std::shared_ptr<Table> result;
  ASSERT_NO_FATAL_FAILURE(DoSimpleRoundtrip(input, /*use_threads=*/false,
                                            /*row_group_size=*/2, {}, &result,
                                            props_store_schema));
  ASSERT_OK(result->ValidateFull());
  ::arrow::AssertSchemaEqual(*schema, *result->schema(), /*check_metadata=*/false);

  // Compare the decoded strings, so the order of the merged dictionary does not matter.
  auto expected = ::arrow::ChunkedArrayFromJSON(
      list(::arrow::utf8()), {R"([["a"], ["b", "a"], ["c", "a"], ["b"]])"});
  ASSERT_OK_AND_ASSIGN(auto decoded,
                       ::arrow::compute::Cast(result->column(0), list(::arrow::utf8())));
  ::arrow::AssertChunkedEqual(*expected, *decoded.chunked_array());
}

TEST(ArrowReadWrite, Map) {
  using ::arrow::field;
  using ::arrow::map;

  auto type = map(::arrow::int16(), ::arrow::utf8());

  const char* json = R"([
      [[1, "a"], [2, "b"]],
      [[3, "c"]],
      [],
      null,
      [[4, "d"], [5, "e"], [6, "f"]]
  ])";
  auto array = ::arrow::ArrayFromJSON(type, json);
  auto table = ::arrow::Table::Make(::arrow::schema({field("root", type)}), {array});
  auto props_store_schema = ArrowWriterProperties::Builder().store_schema()->build();
  CheckSimpleRoundtrip(table, 2, props_store_schema);
}

TEST(ArrowReadWrite, LargeList) {
  using ::arrow::field;
  using ::arrow::large_list;
  using ::arrow::struct_;

  auto type = large_list(::arrow::int16());

  const char* json = R"([
      [1, 2, 3],
      [4, 5, 6],
      [7, 8, 9]])";
  auto array = ::arrow::ArrayFromJSON(type, json);
  auto table = ::arrow::Table::Make(::arrow::schema({field("root", type)}), {array});
  {
    // If the schema is stored, the large_list is restored regardless of
    // the list_type setting
    for (auto list_type : {::arrow::Type::LIST, ::arrow::Type::LARGE_LIST}) {
      ArrowReaderProperties reader_props;
      reader_props.set_list_type(list_type);
      auto writer_props = ArrowWriterProperties::Builder().store_schema()->build();
      CheckSimpleRoundtrip(table, 2, writer_props, reader_props);
    }
  }
  {
    // If the schema is not stored, large_list is read depending on the list_type setting
    ArrowReaderProperties reader_props;
    reader_props.set_list_type(::arrow::Type::LARGE_LIST);
    CheckSimpleRoundtrip(table, 2, default_arrow_writer_properties(), reader_props);
  }
}

template <typename ViewType>
  requires ::arrow::is_list_view_type<ViewType>::value
void CheckListViewRoundTrip(
    const std::shared_ptr<ViewType>& view_type,
    const std::shared_ptr<::arrow::DataType>& fallback_type,
    const ArrowReaderProperties& reader_props = default_arrow_reader_properties()) {
  using ViewArrayType = typename ::arrow::TypeTraits<ViewType>::ArrayType;
  using OffsetArrowType = typename ::arrow::TypeTraits<ViewType>::OffsetType;
  using FallbackArrayType =
      std::conditional_t<std::is_same_v<ViewType, ::arrow::ListViewType>,
                         ::arrow::ListArray, ::arrow::LargeListArray>;

  auto values = ArrayFromJSON(::arrow::int32(), "[1, 2, 3, 4, 5]");
  auto offsets = ArrayFromJSON(::arrow::TypeTraits<OffsetArrowType>::type_singleton(),
                               "[3, 0, 5, 1]");
  auto sizes = ArrayFromJSON(::arrow::TypeTraits<OffsetArrowType>::type_singleton(),
                             "[2, 1, 0, 2]");
  ASSERT_OK_AND_ASSIGN(auto array,
                       ViewArrayType::FromArrays(view_type, *offsets, *sizes, *values,
                                                 default_memory_pool()));

  auto table = Table::Make(
      ::arrow::schema({::arrow::field("root", array->type(), false)}), {array});

  auto props_store_schema = ArrowWriterProperties::Builder().store_schema()->build();
  CheckSimpleRoundtrip(table, 2, props_store_schema);

  ASSERT_OK_AND_ASSIGN(auto expected_array,
                       FallbackArrayType::FromListView(*array, default_memory_pool()));

  auto expected = Table::Make(
      ::arrow::schema({::arrow::field("root", fallback_type, false)}), {expected_array});
  CheckConfiguredRoundtrip(table, expected, ::parquet::default_writer_properties(),
                           default_arrow_writer_properties(), reader_props);
}

TEST(ArrowReadWrite, ListView) {
  CheckListViewRoundTrip(std::make_shared<::arrow::ListViewType>(::arrow::int32()),
                         ::arrow::list(::arrow::int32()));
}

TEST(ArrowReadWrite, LargeListView) {
  ArrowReaderProperties reader_props;
  reader_props.set_list_type(::arrow::Type::LARGE_LIST);
  CheckListViewRoundTrip(std::make_shared<::arrow::LargeListViewType>(::arrow::int32()),
                         ::arrow::large_list(::arrow::int32()), reader_props);
}

TEST(ArrowReadWrite, EmptyListView) {
  auto type = ::arrow::list_view(::arrow::int32());
  auto array = ArrayFromJSON(type, "[]");
  auto table = Table::Make(::arrow::schema({::arrow::field("root", type)}), {array});

  auto props_store_schema = ArrowWriterProperties::Builder().store_schema()->build();
  std::shared_ptr<Table> result;
  ASSERT_NO_FATAL_FAILURE(
      DoRoundtrip(table, 1, &result, default_writer_properties(), props_store_schema));
  ASSERT_OK(result->ValidateFull());

  ASSERT_EQ(1, result->column(0)->num_chunks());
  const auto& list_view =
      checked_cast<const ::arrow::ListViewArray&>(*result->column(0)->chunk(0));
  ASSERT_EQ(0, list_view.length());
  ASSERT_NE(nullptr, list_view.value_offsets());
  ASSERT_EQ(0, list_view.value_offsets()->size());
  ASSERT_NE(nullptr, list_view.value_sizes());
  ASSERT_EQ(0, list_view.value_sizes()->size());
}

struct FixedSizeListTestCase {
  std::shared_ptr<DataType> type;
  std::string json;
};

void PrintTo(const FixedSizeListTestCase& test_case, std::ostream* os) {
  *os << "{type=" << test_case.type->ToString() << ", json=" << test_case.json << "}";
}

class TestFixedSizeListRoundTrip
    : public ::testing::TestWithParam<FixedSizeListTestCase> {};

static const std::vector<FixedSizeListTestCase> kFixedSizeListTestCases = {
    {.type = ::arrow::fixed_size_list(::arrow::int16(), /*list_size=*/3), .json = R"([
          {"root": [1, 2, 3]},
          {"root": [4, 5, 6]},
          {"root": [7, 8, 9]}])"},
    {.type = ::arrow::fixed_size_list(::arrow::int16(), /*list_size=*/3), .json = R"([
          {"root": null},
          {"root": [1, 2, 3]},
          {"root": null},
          {"root": [4, 5, 6]},
          {"root": null}])"},
    {.type = ::arrow::fixed_size_list(::arrow::int16(), /*list_size=*/3), .json = R"([
          {"root": null},
          {"root": null},
          {"root": null}])"},
    {.type = ::arrow::fixed_size_list(
         ::arrow::fixed_size_list(::arrow::int16(), /*list_size=*/2),
         /*list_size=*/2),
     .json = R"([
          {"root": [[1, 2], [3, 4]]},
          {"root": null},
          {"root": [[5, 6], null]},
          {"root": [null, [7, 8]]}])"},
    {.type = ::arrow::list(::arrow::fixed_size_list(::arrow::int16(), /*list_size=*/2)),
     .json = R"([
          {"root": [[1, 2], null, [3, 4]]},
          {"root": null},
          {"root": [null, [5, 6]]},
          {"root": []}])"},
    // Non-nullable fixed-size list under a nullable struct: null struct slots
    // carry no child values
    {.type = ::arrow::struct_(
         {::arrow::field("v", ::arrow::fixed_size_list(::arrow::int16(), /*list_size=*/2),
                         /*nullable=*/false)}),
     .json = R"([
          {"root": {"v": [1, 2]}},
          {"root": null},
          {"root": {"v": [3, 4]}},
          {"root": null}])"}};

TEST_P(TestFixedSizeListRoundTrip, RoundTrip) {
  const auto& test_case = GetParam();
  auto table = ::arrow::TableFromJSON(
      ::arrow::schema({::arrow::field("root", test_case.type)}), {test_case.json});
  auto props_store_schema = ArrowWriterProperties::Builder().store_schema()->build();
  CheckSimpleRoundtrip(table, 2, props_store_schema);
}

INSTANTIATE_TEST_SUITE_P(ArrowReadWrite, TestFixedSizeListRoundTrip,
                         ::testing::ValuesIn(kFixedSizeListTestCases));

std::shared_ptr<ArrowWriterProperties> FiniteVectorWriterProperties(
    bool store_schema = true) {
  ArrowWriterProperties::Builder builder;
  builder.enable_finite_vector_logical_type();
  if (store_schema) {
    builder.store_schema();
  }
  return builder.build();
}

Result<std::shared_ptr<Table>> RoundTripFiniteVector(
    const std::shared_ptr<Table>& table, bool store_schema = true,
    const std::shared_ptr<WriterProperties>& writer_props = default_writer_properties(),
    std::shared_ptr<FileMetaData>* out_metadata = nullptr) {
  ARROW_ASSIGN_OR_RAISE(auto buffer,
                        WriteTableToBuffer(table, table->num_rows(), writer_props,
                                           FiniteVectorWriterProperties(store_schema)));
  ARROW_ASSIGN_OR_RAISE(auto reader, OpenFile(std::make_shared<BufferReader>(buffer),
                                              ::arrow::default_memory_pool()));
  if (out_metadata != nullptr) {
    *out_metadata = reader->parquet_reader()->metadata();
  }
  ARROW_ASSIGN_OR_RAISE(auto result, reader->ReadTable());
  RETURN_NOT_OK(result->ValidateFull());
  return result;
}

void AssertNoNulls(const Array& arr) {
  ASSERT_EQ(arr.null_count(), 0);
  ASSERT_EQ(arr.null_bitmap(), nullptr);
}

class TestFiniteVectorRoundTrip : public ::testing::TestWithParam<FixedSizeListTestCase> {
};

static const std::vector<FixedSizeListTestCase> kFiniteVectorTestCases = {
    {.type = ::arrow::fixed_size_list(::arrow::float32(), 3),
     .json =
         R"([{"root": [1.5, -2.0, 3.25]}, {"root": null}, {"root": [0.0, -0.0, 1e30]}])"},
    // Only the inner FixedSizeList is a FINITE_VECTOR
    {.type = ::arrow::fixed_size_list(::arrow::fixed_size_list(::arrow::float32(), 2), 2),
     .json = R"([{"root": [[1, 2], [3, 4]]}, {"root": null}, {"root": [[5, 6], null]}])"},
    {.type = ::arrow::struct_(
         {::arrow::field("a", ::arrow::int32()),
          ::arrow::field("v", ::arrow::fixed_size_list(::arrow::int32(), 2))}),
     .json = R"([{"root": {"a": 1, "v": [1, 2]}}, {"root": null},
                 {"root": {"a": null, "v": null}}, {"root": {"a": 4, "v": [3, 4]}}])"},
    {.type = ::arrow::fixed_size_list(::arrow::float32(), 2),
     .json = R"([{"root": null}, {"root": null}])"},
    {.type = ::arrow::fixed_size_list(::arrow::float32(), 3), .json = R"([])"},
    {.type = ::arrow::list_view(::arrow::fixed_size_list(::arrow::float32(), 2)),
     .json = R"([{"root": [[1, 2], null, [3, 4]]}, {"root": null}, {"root": []}])"},
    {.type = ::arrow::map(::arrow::fixed_size_list(::arrow::int32(), 2),
                          ::arrow::fixed_size_list(::arrow::float64(), 2)),
     .json = R"([{"root": [[[1, 2], [1.0, 2.0]], [[3, 4], null]]}, {"root": null}])"},
    // Required vector inside a nullable struct inside a list
    {.type = ::arrow::list(::arrow::struct_(
         {::arrow::field("v", ::arrow::fixed_size_list(::arrow::float32(), 2), false)})),
     .json = R"([{"root": [{"v": [1, 2]}, null]}, {"root": null},
                 {"root": []}, {"root": [null, {"v": [3, 4]}]}])"},
};

TEST_P(TestFiniteVectorRoundTrip, RoundTrip) {
  const auto& test_case = GetParam();
  auto table = ::arrow::TableFromJSON(
      ::arrow::schema({::arrow::field("root", test_case.type)}), {test_case.json});
  CheckSimpleRoundtrip(table, 2, FiniteVectorWriterProperties());

  // At least one leaf column is the element of a FINITE_VECTOR-annotated group
  std::shared_ptr<SchemaDescriptor> schema;
  ASSERT_OK(ToParquetSchema(table->schema().get(), *default_writer_properties(),
                            *FiniteVectorWriterProperties(), &schema));
  int num_vectors = 0;
  for (int i = 0; i < schema->num_columns(); ++i) {
    const auto* parent = schema->Column(i)->schema_node()->parent();
    if (parent != nullptr && parent->parent() != nullptr &&
        parent->parent()->logical_type()->is_finite_vector()) {
      ++num_vectors;
    }
  }
  ASSERT_GT(num_vectors, 0);
}

INSTANTIATE_TEST_SUITE_P(ArrowReadWrite, TestFiniteVectorRoundTrip,
                         ::testing::ValuesIn(kFiniteVectorTestCases));

TEST(TestFiniteVectorReadWrite, PaddingHasNoNonNullableChildNulls) {
  // Nullable vector without stored Arrow schema has no padding nulls.
  auto table = ::arrow::TableFromJSON(
      ::arrow::schema(
          {::arrow::field("v", ::arrow::fixed_size_list(::arrow::float32(), 3))}),
      {R"([{"v": [1, 2, 3]}, {"v": null}])"});
  ASSERT_OK_AND_ASSIGN(auto result, RoundTripFiniteVector(table, /*store_schema=*/false));
  ASSERT_FALSE(result->schema()->field(0)->type()->field(0)->nullable());
  const auto& fsl =
      checked_cast<const ::arrow::FixedSizeListArray&>(*result->column(0)->chunk(0));
  ASSERT_EQ(fsl.null_count(), 1);
  AssertNoNulls(*fsl.values());

  auto elem_vec =
      ::arrow::fixed_size_list(::arrow::field("element", ::arrow::float32(), false), 2);
  auto struct_table = ::arrow::TableFromJSON(
      ::arrow::schema({::arrow::field(
          "s", ::arrow::struct_({::arrow::field("v", elem_vec, false)}))}),
      {R"([{"s": {"v": [1.0, 2.0]}}, {"s": null}, {"s": {"v": [3.0, 4.0]}}, {"s": null}])"});
  for (bool store_schema : {false, true}) {
    SCOPED_TRACE(store_schema);
    ASSERT_OK_AND_ASSIGN(auto struct_result,
                         RoundTripFiniteVector(struct_table, store_schema));
    ::arrow::AssertTablesEqual(*struct_table, *struct_result,
                               /*same_chunk_layout=*/false);
    const auto& struct_arr =
        checked_cast<const ::arrow::StructArray&>(*struct_result->column(0)->chunk(0));
    const auto& vec_arr =
        checked_cast<const ::arrow::FixedSizeListArray&>(*struct_arr.field(0));
    ASSERT_EQ(struct_arr.null_count(), 2);
    AssertNoNulls(vec_arr);
    AssertNoNulls(*vec_arr.values());
  }

  // ClearPaddingNulls must recurse past a nullable intermediate field.
  auto nested_table = ::arrow::TableFromJSON(
      ::arrow::schema({::arrow::field(
          "v", ::arrow::fixed_size_list(::arrow::field("element", elem_vec, true), 2))}),
      {R"([{"v": [[1.0, 2.0], [3.0, 4.0]]}, {"v": null}])"});
  ASSERT_OK_AND_ASSIGN(auto nested_result, RoundTripFiniteVector(nested_table));
  ::arrow::AssertTablesEqual(*nested_table, *nested_result, /*same_chunk_layout=*/false);
  const auto& outer_arr = checked_cast<const ::arrow::FixedSizeListArray&>(
      *nested_result->column(0)->chunk(0));
  const auto& inner_arr =
      checked_cast<const ::arrow::FixedSizeListArray&>(*outer_arr.values());
  ASSERT_EQ(outer_arr.null_count(), 1);
  ASSERT_EQ(inner_arr.null_count(), 2);
  AssertNoNulls(*inner_arr.values());
}

TEST(TestFiniteVectorReadWrite, HalfFloat) {
  auto make_half_table = [](const std::string& json) {
    auto values = ArrayFromJSON(::arrow::uint16(), json);
    auto half = std::make_shared<::arrow::HalfFloatArray>(values->length(),
                                                          values->data()->buffers[1]);
    EXPECT_OK_AND_ASSIGN(auto vectors, ::arrow::FixedSizeListArray::FromArrays(half, 2));
    return Table::Make(::arrow::schema({::arrow::field("v", vectors->type())}),
                       {std::make_shared<ChunkedArray>(vectors)});
  };
  // 1.0, -2.0, 0.5, 65504 (largest finite half float)
  CheckSimpleRoundtrip(make_half_table("[15360, 49152, 14336, 31743]"), 2,
                       FiniteVectorWriterProperties());
  for (uint16_t non_finite : {0x7c00, 0xfc00, 0x7e00}) {
    EXPECT_RAISES_WITH_MESSAGE_THAT(
        Invalid, ::testing::HasSubstr("contains a non-finite element"),
        WriteTableToBuffer(make_half_table("[15360, " + std::to_string(non_finite) + "]"),
                           2, default_writer_properties(),
                           FiniteVectorWriterProperties()));
  }
}

class WrapperExtensionType : public ::arrow::ExtensionType {
 public:
  WrapperExtensionType(std::shared_ptr<DataType> storage, std::string name)
      : ::arrow::ExtensionType(std::move(storage)), name_(std::move(name)) {}
  std::string extension_name() const override { return name_; }
  bool ExtensionEquals(const ::arrow::ExtensionType& other) const override {
    return other.extension_name() == name_ &&
           other.storage_type()->Equals(storage_type());
  }
  std::shared_ptr<Array> MakeArray(std::shared_ptr<::arrow::ArrayData> d) const override {
    return std::make_shared<::arrow::ExtensionArray>(std::move(d));
  }
  ::arrow::Result<std::shared_ptr<DataType>> Deserialize(
      std::shared_ptr<DataType> storage, const std::string&) const override {
    return std::make_shared<WrapperExtensionType>(std::move(storage), name_);
  }
  std::string Serialize() const override { return ""; }

 private:
  std::string name_;
};

TEST(TestFiniteVectorReadWrite, NestedExtensionTypes) {
  auto roundtrip_col =
      [](const std::shared_ptr<Array>& col) -> Result<std::shared_ptr<Table>> {
    auto table = Table::Make(::arrow::schema({::arrow::field("v", col->type())}),
                             {std::make_shared<ChunkedArray>(col)});
    std::shared_ptr<FileMetaData> meta;
    ARROW_ASSIGN_OR_RAISE(auto result,
                          RoundTripFiniteVector(table, /*store_schema=*/true,
                                                default_writer_properties(), &meta));
    EXPECT_TRUE(meta->schema()->group_node()->field(0)->logical_type()->Equals(
        *LogicalType::FiniteVector(2)));
    return result;
  };

  // Extension<Extension<FixedSizeList<float>[2]>>: every layer must be unwrapped.
  auto storage_type = ::arrow::fixed_size_list(::arrow::float32(), 2);
  auto inner = std::make_shared<WrapperExtensionType>(storage_type, "test.inner");
  auto outer = std::make_shared<WrapperExtensionType>(inner, "test.outer");
  auto storage = ArrayFromJSON(storage_type, "[[1, 2], null, [3, 4]]");
  ASSERT_OK_AND_ASSIGN(auto result,
                       roundtrip_col(::arrow::ExtensionType::WrapArray(
                           outer, ::arrow::ExtensionType::WrapArray(inner, storage))));
  ASSERT_OK_AND_ASSIGN(auto read_values, ::arrow::compute::Cast(
                                             *result->column(0)->chunk(0), storage_type));
  ::arrow::AssertArraysEqual(*storage, *read_values, /*verbose=*/true);

  // Extension type on the vector element is unwrapped for schema & value validation.
  auto elem_ext = std::make_shared<WrapperExtensionType>(::arrow::float32(), "test.elem");
  auto make_elem_ext = [&](const char* json) {
    auto wrapped = ::arrow::ExtensionType::WrapArray(
        elem_ext, ArrayFromJSON(::arrow::float32(), json));
    return ::arrow::FixedSizeListArray::FromArrays(wrapped, 2);
  };
  ASSERT_OK_AND_ASSIGN(auto elem_ext_vecs, make_elem_ext("[1.0, 2.0, 3.0, 4.0]"));
  ASSERT_OK_AND_ASSIGN(result, roundtrip_col(elem_ext_vecs));
  const auto& fsl =
      checked_cast<const ::arrow::FixedSizeListArray&>(*result->column(0)->chunk(0));
  ::arrow::AssertArraysEqual(*ArrayFromJSON(::arrow::float32(), "[1.0, 2.0, 3.0, 4.0]"),
                             *fsl.values(), /*verbose=*/true);
  for (const char* bad_json : {"[1.0, NaN]", "[1.0, null]"}) {
    ASSERT_OK_AND_ASSIGN(auto bad_vecs, make_elem_ext(bad_json));
    EXPECT_RAISES_WITH_MESSAGE_THAT(
        Invalid, ::testing::HasSubstr("FINITE_VECTOR column 'v.list.element'"),
        roundtrip_col(bad_vecs));
  }
}

TEST(TestFiniteVectorReadWrite, InvalidElements) {
  auto write = [](const std::shared_ptr<DataType>& type, const std::string& json) {
    auto table =
        ::arrow::TableFromJSON(::arrow::schema({::arrow::field("v", type)}), {json});
    return WriteTableToBuffer(table, table->num_rows(), default_writer_properties(),
                              FiniteVectorWriterProperties());
  };
  for (const auto& value_type : {::arrow::float32(), ::arrow::float64()}) {
    SCOPED_TRACE(value_type->ToString());
    auto type = ::arrow::fixed_size_list(value_type, 2);
    for (const char* value : {"NaN", "Inf", "-Inf"}) {
      EXPECT_RAISES_WITH_MESSAGE_THAT(
          Invalid,
          ::testing::HasSubstr("FINITE_VECTOR column 'v.list.element' contains a "
                               "non-finite element"),
          write(type, std::string(R"([{"v": [1, 2]}, {"v": [3, )") + value + "]}]"));
    }
    EXPECT_RAISES_WITH_MESSAGE_THAT(
        Invalid,
        ::testing::HasSubstr(
            "FINITE_VECTOR column 'v.list.element' contains a null element"),
        write(type, R"([{"v": [1, 2]}, {"v": [3, null]}])"));
  }
  EXPECT_RAISES_WITH_MESSAGE_THAT(
      Invalid, ::testing::HasSubstr("contains a null element"),
      write(::arrow::fixed_size_list(::arrow::int32(), 2), R"([{"v": [null, 1]}])"));

  // Same data is fine when written as an ordinary LIST
  auto table = ::arrow::TableFromJSON(
      ::arrow::schema(
          {::arrow::field("v", ::arrow::fixed_size_list(::arrow::float32(), 2))}),
      {R"([{"v": [NaN, null]}])"});
  ASSERT_OK(WriteTableToBuffer(table, 1, default_writer_properties(),
                               default_arrow_writer_properties()));
}

TEST(TestFiniteVectorReadWrite, ElementsUnderNullParentsAreNotValidated) {
  auto expect_write_ok = [](const std::shared_ptr<Array>& col) {
    ASSERT_OK(col->ValidateFull());
    auto schema = ::arrow::schema({::arrow::field("v", col->type())});
    auto table = Table::Make(schema, {std::make_shared<ChunkedArray>(col)});
    ASSERT_OK(WriteTableToBuffer(table, col->length(), default_writer_properties(),
                                 FiniteVectorWriterProperties()));
    ASSERT_OK_AND_ASSIGN(
        auto writer,
        FileWriter::Open(*schema, ::arrow::default_memory_pool(), CreateOutputStream(),
                         default_writer_properties(), FiniteVectorWriterProperties()));
    ASSERT_OK(writer->WriteRecordBatch(
        *::arrow::RecordBatch::Make(schema, col->length(), {col})));
    ASSERT_OK(writer->Close());
  };
  // Values under null vectors or null ancestors are not written and so may be anything.
  auto values = ArrayFromJSON(::arrow::float32(), "[1, 2, NaN, null, 5, 6]");
  ASSERT_OK_AND_ASSIGN(auto vectors, ::arrow::FixedSizeListArray::FromArrays(values, 2));
  ASSERT_OK_AND_ASSIGN(auto null_bitmap,
                       ::arrow::internal::BytesToBits(std::vector<uint8_t>{1, 0, 1}));
  expect_write_ok(std::make_shared<::arrow::FixedSizeListArray>(vectors->type(), 3,
                                                                values, null_bitmap, 1));
  ASSERT_OK_AND_ASSIGN(
      auto structs,
      ::arrow::StructArray::Make({vectors}, {::arrow::field("v", vectors->type())},
                                 null_bitmap, 1));
  expect_write_ok(structs);

  // Sliced FixedSizeList: invalid values outside the slice must not be checked.
  auto slice_values = ArrayFromJSON(::arrow::float32(), "[NaN, null, 1, 2, 3, 4]");
  ASSERT_OK_AND_ASSIGN(auto slice_vectors,
                       ::arrow::FixedSizeListArray::FromArrays(slice_values, 2));
  expect_write_ok(slice_vectors->Slice(1, 2));

  // Sliced Struct: invalid values outside the slice or under null rows are skipped.
  auto struct_values = ArrayFromJSON(::arrow::float32(), "[NaN, null, 1, 2, NaN, null]");
  ASSERT_OK_AND_ASSIGN(auto struct_vectors,
                       ::arrow::FixedSizeListArray::FromArrays(struct_values, 2));
  ASSERT_OK_AND_ASSIGN(auto slice_bitmap,
                       ::arrow::internal::BytesToBits(std::vector<uint8_t>{1, 1, 0}));
  ASSERT_OK_AND_ASSIGN(
      auto sliced_structs,
      ::arrow::StructArray::Make({struct_vectors},
                                 {::arrow::field("v", struct_vectors->type())},
                                 slice_bitmap, 1));
  expect_write_ok(sliced_structs->Slice(1, 2));
}

TEST(TestFiniteVectorReadWrite, InvalidLengthInFile) {
  auto expect_invalid_length = [](Repetition::type repetition,
                                  const std::vector<int16_t>& def_levels,
                                  const std::vector<int16_t>& rep_levels,
                                  const std::vector<float>& values) {
    auto element =
        PrimitiveNode::Make("element", Repetition::REQUIRED, ParquetType::FLOAT);
    auto list = GroupNode::Make("list", Repetition::REPEATED, {element});
    auto vector = GroupNode::Make("v", repetition, {list}, LogicalType::FiniteVector(3));
    auto schema = std::static_pointer_cast<GroupNode>(
        GroupNode::Make("schema", Repetition::REQUIRED, {vector}));
    auto sink = CreateOutputStream();
    auto writer = ParquetFileWriter::Open(sink, schema);
    RowGroupWriter* rg_writer = writer->AppendRowGroup();
    auto* col_writer = static_cast<FloatWriter*>(rg_writer->NextColumn());
    col_writer->WriteBatch(static_cast<int64_t>(def_levels.size()), def_levels.data(),
                           rep_levels.data(), values.empty() ? nullptr : values.data());
    col_writer->Close();
    rg_writer->Close();
    writer->Close();
    ASSERT_OK_AND_ASSIGN(auto buffer, sink->Finish());
    ASSERT_OK_AND_ASSIGN(auto reader, OpenFile(std::make_shared<BufferReader>(buffer),
                                               ::arrow::default_memory_pool()));
    EXPECT_RAISES_WITH_MESSAGE_THAT(
        Invalid, ::testing::HasSubstr("Expected all lists to be of size=3"),
        reader->ReadTable());
  };

  // Optional [1, 2, 3], null, [4, 5]
  expect_invalid_length(Repetition::OPTIONAL, {2, 2, 2, 0, 2, 2}, {0, 1, 1, 0, 0, 1},
                        {1, 2, 3, 4, 5});
  // Required empty list (def_level = 0)
  expect_invalid_length(Repetition::REQUIRED, {0}, {0}, {});
}

TEST(TestFiniteVectorReadWrite, ParquetTestingInteroperability) {
  // Interoperability fixtures from apache/parquet-testing#133 (generated by
  // parquet-java): finite_vector_v1.parquet uses V1 pages (with vectors split across
  // pages); finite_vector_v2.parquet uses V2 pages with PLAIN, dictionary,
  // DELTA_BINARY_PACKED, DELTA_BYTE_ARRAY and RLE encodings.
  auto req_vec = [](std::shared_ptr<DataType> value_type, int32_t list_size) {
    return ::arrow::fixed_size_list(
        ::arrow::field("element", std::move(value_type), /*nullable=*/false), list_size);
  };
  auto req_field = [&](const char* name, std::shared_ptr<DataType> value_type,
                       int32_t list_size, bool nullable = false) {
    return ::arrow::field(name, req_vec(std::move(value_type), list_size), nullable);
  };
  auto expected_schema = ::arrow::schema({
      req_field("vector_float", ::arrow::float32(), 5),
      req_field("vector_double", ::arrow::float64(), 3),
      req_field("vector_flba", ::arrow::float16(), 2),
      req_field("vector_i64", ::arrow::int64(), 2),
      req_field("vector_i32", ::arrow::int32(), 1),
      req_field("vector_short", ::arrow::int16(), 1),
      req_field("vector_unsigned_long", ::arrow::uint64(), 1),
      req_field("vector_int_decimal", ::arrow::decimal128(9, 2), 1),
      req_field("vector_flba_decimal", ::arrow::decimal128(9, 2), 1),
      req_field("vector_decimal64", ::arrow::decimal128(18, 2), 1),
      req_field("vector_boolean", ::arrow::boolean(), 2),
      ::arrow::field("vector_nested",
                     ::arrow::struct_({req_field("vec", ::arrow::int32(), 2)}), true),
      req_field("vector_nullable", ::arrow::int32(), 2, /*nullable=*/true),
      ::arrow::field(
          "vector_list",
          ::arrow::list(req_field("element", ::arrow::int32(), 2, /*nullable=*/true)),
          false),
  });

  // Build expected columns for rows i = 0..5.
  constexpr int64_t kNumRows = 6;
  ::arrow::FloatBuilder float_builder;
  ::arrow::DoubleBuilder double_builder;
  ::arrow::UInt16Builder half_bits_builder;
  for (int i = 0; i < kNumRows; ++i) {
    ASSERT_OK(
        float_builder.AppendValues({static_cast<float>(i) + 0.5f, -0.0f,
                                    std::bit_cast<float>(uint32_t{1}), -0.25f, 100.0f}));
    ASSERT_OK(double_builder.AppendValues(
        {static_cast<double>(i) + 0.25, -0.0, std::bit_cast<double>(uint64_t{1})}));
    // FLOAT16: [-0.0 (0x8000), 2^-24 (0x0001)]
    ASSERT_OK(half_bits_builder.AppendValues({uint16_t{0x8000}, uint16_t{0x0001}}));
  }
  ASSERT_OK_AND_ASSIGN(auto float_values, float_builder.Finish());
  ASSERT_OK_AND_ASSIGN(auto double_values, double_builder.Finish());
  ASSERT_OK_AND_ASSIGN(auto half_bits, half_bits_builder.Finish());
  auto half_values = std::make_shared<::arrow::HalfFloatArray>(
      half_bits->length(), half_bits->data()->buffers[1]);
  auto make_fsl = [&](int idx, const std::shared_ptr<Array>& vals) {
    return ::arrow::FixedSizeListArray::FromArrays(vals,
                                                   expected_schema->field(idx)->type());
  };
  ASSERT_OK_AND_ASSIGN(auto expected_float, make_fsl(0, float_values));
  ASSERT_OK_AND_ASSIGN(auto expected_double, make_fsl(1, double_values));
  ASSERT_OK_AND_ASSIGN(auto expected_flba, make_fsl(2, half_values));

  auto repeat_json = [&](int field_idx, const std::string& item) {
    std::string json = "[" + item;
    for (int i = 1; i < kNumRows; ++i) json += ", " + item;
    return ArrayFromJSON(expected_schema->field(field_idx)->type(), json + "]");
  };
  auto expected = Table::Make(
      expected_schema,
      {
          expected_float,
          expected_double,
          expected_flba,
          repeat_json(3, "[9, 10]"),
          ArrayFromJSON(expected_schema->field(4)->type(),
                        "[[0], [1], [2], [3], [4], [5]]"),
          repeat_json(5, "[-7]"),
          repeat_json(6, "[18446744073709551615]"),
          repeat_json(7, R"(["1.25"])"),
          repeat_json(8, R"(["317.44"])"),
          repeat_json(9, R"(["1234567890123456.78"])"),
          repeat_json(10, "[true, false]"),
          ArrayFromJSON(expected_schema->field(11)->type(),
                        R"([{"vec": [7, 8]}, null, {"vec": [7, 8]},
                            {"vec": [7, 8]}, null, {"vec": [7, 8]}])"),
          ArrayFromJSON(expected_schema->field(12)->type(),
                        "[null, null, [7, 8], [7, 8], [7, 8], [7, 8]]"),
          ArrayFromJSON(expected_schema->field(13)->type(),
                        "[[], [null], [[1, 2]], [[3, 4], [5, 6]], [null, [7, 8]], "
                        "[[9, 10], null, [11, 12]]]"),
      });

  for (const char* filename : {"finite_vector_v1.parquet", "finite_vector_v2.parquet"}) {
    SCOPED_TRACE(filename);
    auto parquet_reader =
        ParquetFileReader::OpenFile(test::get_data_file(filename), /*memory_map=*/false);
    const SchemaDescriptor* parquet_schema = parquet_reader->metadata()->schema();
    ASSERT_EQ(parquet_schema->num_columns(), 14);
    for (int col = 0; col < parquet_schema->num_columns(); ++col) {
      const auto* vector_node =
          parquet_schema->Column(col)->schema_node()->parent()->parent();
      ASSERT_TRUE(vector_node->logical_type()->is_finite_vector()) << col;
      ASSERT_EQ(vector_node->converted_type(), ConvertedType::LIST) << col;
    }
    if (std::string_view(filename) == "finite_vector_v1.parquet") {
      auto page_reader = parquet_reader->RowGroup(0)->GetColumnPageReader(0);
      int num_pages = 0;
      while (page_reader->NextPage() != nullptr) {
        ++num_pages;
      }
      ASSERT_GT(num_pages, 1);
    }

    ASSERT_OK_AND_ASSIGN(auto reader, FileReader::Make(::arrow::default_memory_pool(),
                                                       std::move(parquet_reader)));
    ASSERT_OK_AND_ASSIGN(auto actual, reader->ReadTable());
    ASSERT_OK(actual->ValidateFull());
    ASSERT_TRUE(actual->schema()->Equals(*expected_schema, /*check_metadata=*/false));
    ::arrow::AssertTablesEqual(*expected, *actual, /*same_chunk_layout=*/false);

    // Check -0.0 sign bits on float32 and float64 (AssertTablesEqual treats -0.0 == 0.0)
    ASSERT_OK_AND_ASSIGN(auto combined, actual->CombineChunks());
    const auto& actual_floats = checked_cast<const ::arrow::FloatArray&>(
        *checked_cast<const ::arrow::FixedSizeListArray&>(*combined->column(0)->chunk(0))
             .values());
    const auto& actual_doubles = checked_cast<const ::arrow::DoubleArray&>(
        *checked_cast<const ::arrow::FixedSizeListArray&>(*combined->column(1)->chunk(0))
             .values());
    for (int i = 0; i < kNumRows; ++i) {
      ASSERT_EQ(std::bit_cast<uint32_t>(actual_floats.Value(i * 5 + 1)),
                uint32_t{0x80000000});
      ASSERT_EQ(std::bit_cast<uint64_t>(actual_doubles.Value(i * 3 + 1)),
                uint64_t{0x8000000000000000ULL});
    }

    // Re-writing the fixture table with FINITE_VECTOR enabled round-trips cleanly
    CheckSimpleRoundtrip(actual, actual->num_rows(),
                         FiniteVectorWriterProperties(/*store_schema=*/false));
  }
}

TEST(TestFiniteVectorReadWrite, AppendRowGroupsSchemaEquality) {
  auto write_meta = [](const std::shared_ptr<DataType>& type, const char* json,
                       const std::shared_ptr<ArrowWriterProperties>& props)
      -> Result<std::shared_ptr<FileMetaData>> {
    auto table =
        ::arrow::TableFromJSON(::arrow::schema({::arrow::field("v", type)}), {json});
    ARROW_ASSIGN_OR_RAISE(
        auto buf,
        WriteTableToBuffer(table, table->num_rows(), default_writer_properties(), props));
    return ParquetFileReader::Open(std::make_shared<BufferReader>(buf))->metadata();
  };
  auto vec2 = ::arrow::fixed_size_list(
      ::arrow::field("element", ::arrow::float32(), /*nullable=*/false), 2);
  auto vec3 = ::arrow::fixed_size_list(
      ::arrow::field("element", ::arrow::float32(), /*nullable=*/false), 3);
  auto list_req =
      ::arrow::list(::arrow::field("element", ::arrow::float32(), /*nullable=*/false));

  ASSERT_OK_AND_ASSIGN(auto meta_v2_a, write_meta(vec2, R"([{"v": [1, 2]}])",
                                                  FiniteVectorWriterProperties()));
  ASSERT_OK_AND_ASSIGN(auto meta_v2_b, write_meta(vec2, R"([{"v": [3, 4]}])",
                                                  FiniteVectorWriterProperties()));
  ASSERT_OK_AND_ASSIGN(auto meta_v3, write_meta(vec3, R"([{"v": [1, 2, 3]}])",
                                                FiniteVectorWriterProperties()));
  ASSERT_OK_AND_ASSIGN(auto meta_list, write_meta(list_req, R"([{"v": [1, 2]}])",
                                                  default_arrow_writer_properties()));

  ASSERT_NO_THROW(meta_v2_a->AppendRowGroups(*meta_v2_b));
  EXPECT_EQ(meta_v2_a->num_row_groups(), 2);
  EXPECT_THAT([&] { meta_v2_a->AppendRowGroups(*meta_v3); },
              ::testing::ThrowsMessage<ParquetException>(::testing::AllOf(
                  ::testing::HasSubstr("FiniteVector(num_elements=2)"),
                  ::testing::HasSubstr("FiniteVector(num_elements=3)"))));
  EXPECT_THROW(meta_v2_a->AppendRowGroups(*meta_list), ParquetException);
}

TEST(TestFiniteVectorReadWrite, InvalidSchemaOnWrite) {
  auto open_writer = [](const std::shared_ptr<::arrow::Schema>& schema) {
    return FileWriter::Open(*schema, ::arrow::default_memory_pool(), CreateOutputStream(),
                            default_writer_properties(), FiniteVectorWriterProperties());
  };
  auto schema = [](const std::shared_ptr<DataType>& type, const char* name = "v") {
    return ::arrow::schema({::arrow::field(name, type)});
  };
  auto fsl_req = [](int32_t size) {
    return ::arrow::fixed_size_list(::arrow::field("item", ::arrow::float32(), false),
                                    size);
  };
  auto vec2_f32 = ::arrow::fixed_size_list(::arrow::float32(), 2);
  auto vec3_f32 = ::arrow::fixed_size_list(::arrow::float32(), 3);
  auto good_batch = ::arrow::RecordBatchFromJSON(schema(vec2_f32), R"([{"v": [1, 2]}])");
  auto bad_batch =
      ::arrow::RecordBatchFromJSON(schema(vec3_f32), R"([{"v": [1, 2, 3]}])");
  ASSERT_OK(good_batch->ValidateFull());
  ASSERT_OK(bad_batch->ValidateFull());

  // Dimension mismatch is rejected and leaves both writers usable.
  ASSERT_OK_AND_ASSIGN(auto batch_writer, open_writer(schema(vec2_f32)));
  EXPECT_RAISES_WITH_MESSAGE_THAT(Invalid, ::testing::HasSubstr("does not match"),
                                  batch_writer->WriteRecordBatch(*bad_batch));
  ASSERT_OK(batch_writer->WriteRecordBatch(*good_batch));
  ASSERT_OK(batch_writer->Close());

  ASSERT_OK_AND_ASSIGN(auto col_writer, open_writer(schema(vec2_f32)));
  ASSERT_OK(col_writer->NewRowGroup());
  EXPECT_RAISES_WITH_MESSAGE_THAT(Invalid, ::testing::HasSubstr("does not match"),
                                  col_writer->WriteColumnChunk(*bad_batch->column(0)));
  ASSERT_OK(col_writer->WriteColumnChunk(*good_batch->column(0)));
  ASSERT_OK(col_writer->Close());

  auto ext3 = ::arrow::ExtensionType::WrapArray(
      std::make_shared<WrapperExtensionType>(vec3_f32, "test.vec3"),
      ArrayFromJSON(vec3_f32, "[[1, 2, 3]]"));
  const std::vector<
      std::pair<std::shared_ptr<::arrow::Schema>, std::shared_ptr<::arrow::RecordBatch>>>
      cases = {
          {schema(vec2_f32),
           ::arrow::RecordBatchFromJSON(schema(::arrow::list(::arrow::float32())),
                                        R"([{"v": [1.0, 2.0]}])")},
          {schema(vec2_f32), ::arrow::RecordBatch::Make(schema(ext3->type()), 1, {ext3})},
          {schema(::arrow::fixed_size_list(::arrow::float16(), 2)),
           ::arrow::RecordBatchFromJSON(
               schema(::arrow::fixed_size_list(::arrow::fixed_size_binary(2), 2)),
               R"([{"v": ["ab", "cd"]}])")},
          {schema(::arrow::struct_({::arrow::field("v", fsl_req(2), false),
                                    ::arrow::field("i", ::arrow::int32(), false)}),
                  "s"),
           ::arrow::RecordBatchFromJSON(
               schema(
                   ::arrow::struct_({::arrow::field(
                       "w",
                       ::arrow::struct_({::arrow::field("v", fsl_req(3), false),
                                         ::arrow::field("i", ::arrow::int32(), false)}),
                       false)}),
                   "s"),
               R"([{"s": {"w": {"v": [1, 2, 3], "i": 4}}}])")},
          {schema(::arrow::fixed_size_list(::arrow::decimal128(8, 2), 2)),
           ::arrow::RecordBatchFromJSON(
               schema(::arrow::fixed_size_list(::arrow::decimal128(8, 1), 2)),
               R"([{"v": ["12.3", "4.5"]}])")},
          {schema(::arrow::fixed_size_list(::arrow::int8(), 2)),
           ::arrow::RecordBatchFromJSON(
               schema(::arrow::fixed_size_list(::arrow::int32(), 2)),
               R"([{"v": [256, 129]}])")},
          {schema(::arrow::struct_({::arrow::field("v", vec2_f32, true)}), "s"),
           ::arrow::RecordBatchFromJSON(
               schema(::arrow::struct_({::arrow::field("v", vec2_f32, false)}), "s"),
               R"([{"s": {"v": [1, 2]}}])")},
      };
  for (size_t i = 0; i < cases.size(); ++i) {
    SCOPED_TRACE(i);
    ASSERT_OK(cases[i].second->ValidateFull());
    ASSERT_OK_AND_ASSIGN(auto bw, open_writer(cases[i].first));
    EXPECT_RAISES_WITH_MESSAGE_THAT(Invalid, ::testing::HasSubstr("does not match"),
                                    bw->WriteRecordBatch(*cases[i].second));
    ASSERT_OK_AND_ASSIGN(auto cw, open_writer(cases[i].first));
    ASSERT_OK(cw->NewRowGroup());
    EXPECT_RAISES_WITH_MESSAGE_THAT(Invalid, ::testing::HasSubstr("does not match"),
                                    cw->WriteColumnChunk(*cases[i].second->column(0)));
  }
}

TEST(TestFiniteVectorReadWrite, RejectedRecordBatchRecovery) {
  auto write_and_read = [](const std::shared_ptr<::arrow::Schema>& schema,
                           const std::shared_ptr<::arrow::RecordBatch>& bad_batch,
                           const std::shared_ptr<::arrow::RecordBatch>& good_batch,
                           const std::shared_ptr<WriterProperties>& writer_props,
                           bool use_threads, const char* expected_substr,
                           std::shared_ptr<::arrow::RecordBatch> prefix = nullptr) {
    ASSERT_OK(bad_batch->ValidateFull());
    ASSERT_OK(good_batch->ValidateFull());
    auto arrow_props = ArrowWriterProperties::Builder()
                           .enable_finite_vector_logical_type()
                           ->set_use_threads(use_threads)
                           ->store_schema()
                           ->build();
    auto sink = CreateOutputStream();
    ASSERT_OK_AND_ASSIGN(auto writer,
                         FileWriter::Open(*schema, ::arrow::default_memory_pool(), sink,
                                          writer_props, arrow_props));
    std::vector<std::shared_ptr<::arrow::RecordBatch>> expected_batches;
    if (prefix != nullptr) {
      ASSERT_OK(prefix->ValidateFull());
      ASSERT_OK(writer->WriteRecordBatch(*prefix));
      expected_batches.push_back(std::move(prefix));
    }
    EXPECT_RAISES_WITH_MESSAGE_THAT(Invalid, ::testing::HasSubstr(expected_substr),
                                    writer->WriteRecordBatch(*bad_batch));
    ASSERT_OK(writer->WriteRecordBatch(*good_batch));
    expected_batches.push_back(good_batch);
    ASSERT_OK(writer->Close());
    ASSERT_OK_AND_ASSIGN(auto buf, sink->Finish());
    ASSERT_OK_AND_ASSIGN(auto reader, OpenFile(std::make_shared<BufferReader>(buf),
                                               ::arrow::default_memory_pool()));
    ASSERT_OK_AND_ASSIGN(auto actual, reader->ReadTable());
    ASSERT_OK(actual->ValidateFull());
    ASSERT_OK_AND_ASSIGN(auto expected, Table::FromRecordBatches(expected_batches));
    ::arrow::AssertTablesEqual(*expected, *actual, /*same_chunk_layout=*/false);
  };

  auto mc_schema = ::arrow::schema(
      {::arrow::field("id", ::arrow::int32()),
       ::arrow::field("v", ::arrow::fixed_size_list(::arrow::float32(), 2))});
  auto mc_good =
      ::arrow::RecordBatchFromJSON(mc_schema, R"([{"id": 2, "v": [3.0, 4.0]}])");
  for (bool use_threads : {false, true}) {
    for (const char* bad_json :
         {R"([{"id": 1, "v": [1.0, NaN]}])", R"([{"id": 1, "v": [1.0, null]}])"}) {
      SCOPED_TRACE(std::string(use_threads ? "threaded " : "serial ") + bad_json);
      write_and_read(mc_schema, ::arrow::RecordBatchFromJSON(mc_schema, bad_json),
                     mc_good, default_writer_properties(), use_threads,
                     "FINITE_VECTOR column");
    }
  }

  // Missing trailing FINITE_VECTOR column must return Invalid without committing data
  auto partial_bad = ::arrow::RecordBatchFromJSON(
      ::arrow::schema({::arrow::field("id", ::arrow::int32())}), R"([{"id": 1}])");
  write_and_read(mc_schema, partial_bad, mc_good, default_writer_properties(), false,
                 "does not match");

  // Partially-filled row group spanning multiple slices
  auto rg_schema = ::arrow::schema(
      {::arrow::field("v", ::arrow::fixed_size_list(::arrow::float32(), 2))});
  auto rg_props = WriterProperties::Builder().max_row_group_length(2)->build();
  write_and_read(rg_schema,
                 ::arrow::RecordBatchFromJSON(
                     rg_schema, R"([{"v": null}, {"v": [3, 4]}, {"v": [5, NaN]}])"),
                 ::arrow::RecordBatchFromJSON(
                     rg_schema, R"([{"v": null}, {"v": [3, 4]}, {"v": [5, 6]}])"),
                 rg_props, false, "FINITE_VECTOR column",
                 ::arrow::RecordBatchFromJSON(rg_schema, R"([{"v": [1, 2]}])"));

  // Direct nested array validation across container types (including masked and sliced)
  auto fsl2 = ::arrow::fixed_size_list(::arrow::float32(), 2);
  const std::vector<std::tuple<std::shared_ptr<DataType>, const char*, const char*>>
      nested_cases = {
          {::arrow::list(fsl2), R"([{"c": [null, [1, NaN]]}])",
           R"([{"c": [null, [1, 2]]}])"},
          {::arrow::large_list(fsl2), R"([{"c": [[1, 2], [3, NaN]]}])",
           R"([{"c": [[1, 2], [3, 4]]}])"},
          {::arrow::list_view(fsl2), R"([{"c": [[1, 2], null, [3, NaN]]}])",
           R"([{"c": [[1, 2], null, [3, 4]]}])"},
          {::arrow::map(::arrow::int32(), fsl2), R"([{"c": [[1, [2, NaN]]]}])",
           R"([{"c": [[1, [2, 3]]]}])"},
          {::arrow::fixed_size_list(fsl2, 2), R"([{"c": [[1, 2], [3, NaN]]}])",
           R"([{"c": [[1, 2], [3, 4]]}])"},
          {::arrow::struct_({::arrow::field("v", fsl2)}), R"([{"c": {"v": [1, NaN]}}])",
           R"([{"c": {"v": [1, 2]}}])"},
      };
  for (const auto& [type, bad_json, good_json] : nested_cases) {
    SCOPED_TRACE(type->ToString());
    auto nested_schema = ::arrow::schema({::arrow::field("c", type)});
    write_and_read(nested_schema, ::arrow::RecordBatchFromJSON(nested_schema, bad_json),
                   ::arrow::RecordBatchFromJSON(nested_schema, good_json),
                   default_writer_properties(), false, "FINITE_VECTOR column");
  }

  // Non-nullable FINITE_VECTOR or ancestor fields ignore null bitmaps in PathBuilder,
  // so validation must inspect masked slots too.
  auto bad_values = ArrayFromJSON(::arrow::float32(), "[NaN, 1.0]");
  ASSERT_OK_AND_ASSIGN(auto one_null,
                       ::arrow::internal::BytesToBits(std::vector<uint8_t>{0}));
  auto bad_fsl =
      std::make_shared<::arrow::FixedSizeListArray>(fsl2, 1, bad_values, one_null, 1);
  ASSERT_OK(bad_fsl->ValidateFull());
  auto req_fsl_schema = ::arrow::schema({::arrow::field("v", fsl2, /*nullable=*/false)});
  {
    ASSERT_OK_AND_ASSIGN(
        auto writer, FileWriter::Open(*req_fsl_schema, ::arrow::default_memory_pool(),
                                      CreateOutputStream(), default_writer_properties(),
                                      FiniteVectorWriterProperties()));
    EXPECT_RAISES_WITH_MESSAGE_THAT(Invalid,
                                    ::testing::HasSubstr("contains a non-finite element"),
                                    writer->WriteRecordBatch(*::arrow::RecordBatch::Make(
                                        req_fsl_schema, 1, {bad_fsl})));
    ASSERT_OK(writer->WriteRecordBatch(
        *::arrow::RecordBatchFromJSON(req_fsl_schema, R"([{"v": [1.0, 2.0]}])")));
    ASSERT_OK(writer->Close());
  }

  ASSERT_OK_AND_ASSIGN(auto valid_fsl,
                       ::arrow::FixedSizeListArray::FromArrays(bad_values, 2));
  ASSERT_OK_AND_ASSIGN(
      auto bad_struct,
      ::arrow::StructArray::Make({valid_fsl}, {::arrow::field("v", fsl2)}, one_null, 1));
  ASSERT_OK(bad_struct->ValidateFull());
  auto req_struct_schema =
      ::arrow::schema({::arrow::field("s", bad_struct->type(), /*nullable=*/false)});
  {
    ASSERT_OK_AND_ASSIGN(
        auto writer, FileWriter::Open(*req_struct_schema, ::arrow::default_memory_pool(),
                                      CreateOutputStream(), default_writer_properties(),
                                      FiniteVectorWriterProperties()));
    EXPECT_RAISES_WITH_MESSAGE_THAT(Invalid,
                                    ::testing::HasSubstr("contains a non-finite element"),
                                    writer->WriteRecordBatch(*::arrow::RecordBatch::Make(
                                        req_struct_schema, 1, {bad_struct})));
    ASSERT_OK(writer->Close());
  }

  // Multi-vector threaded validation.
  auto mv_schema =
      ::arrow::schema({::arrow::field("v1", fsl2), ::arrow::field("v2", fsl2)});
  write_and_read(mv_schema,
                 ::arrow::RecordBatchFromJSON(
                     mv_schema, R"([{"v1": [1.0, 2.0], "v2": [3.0, NaN]}])"),
                 ::arrow::RecordBatchFromJSON(
                     mv_schema, R"([{"v1": [1.0, 2.0], "v2": [3.0, 4.0]}])"),
                 default_writer_properties(), /*use_threads=*/true,
                 "FINITE_VECTOR column");

  // Coalesced, empty, and non-contiguous ListView ranges.
  auto lv_values = ArrayFromJSON(fsl2, "[[1, 2], [NaN, 8], [3, 4], [5, 6]]");
  ASSERT_OK_AND_ASSIGN(auto good_lv,
                       ::arrow::ListViewArray::FromArrays(
                           *ArrayFromJSON(::arrow::int32(), "[2, 0, 3, 0]"),
                           *ArrayFromJSON(::arrow::int32(), "[1, 0, 1, 1]"), *lv_values));
  ASSERT_OK_AND_ASSIGN(auto bad_lv,
                       ::arrow::ListViewArray::FromArrays(
                           *ArrayFromJSON(::arrow::int32(), "[2, 3, 1]"),
                           *ArrayFromJSON(::arrow::int32(), "[1, 1, 1]"), *lv_values));
  auto lv_schema = ::arrow::schema({::arrow::field("c", good_lv->type())});
  write_and_read(lv_schema, ::arrow::RecordBatch::Make(lv_schema, 3, {bad_lv}),
                 ::arrow::RecordBatch::Make(lv_schema, 4, {good_lv}),
                 default_writer_properties(), /*use_threads=*/false,
                 "FINITE_VECTOR column");
}

TEST(TestFiniteVectorReadWrite, ValidationMemoryBoundedByRowGroup) {
  constexpr int64_t kNumRows = 4096;
  constexpr int32_t kDim = 256;
  ::arrow::FloatBuilder val_builder(::arrow::default_memory_pool());
  ASSERT_OK(val_builder.Resize(kNumRows * kDim));
  for (int64_t i = 0; i < kNumRows * kDim; ++i) {
    val_builder.UnsafeAppend(static_cast<float>(i % 100));
  }
  ASSERT_OK_AND_ASSIGN(auto values, val_builder.Finish());
  ASSERT_OK_AND_ASSIGN(auto vectors,
                       ::arrow::FixedSizeListArray::FromArrays(values, kDim));
  ASSERT_OK(vectors->ValidateFull());
  auto schema = ::arrow::schema({::arrow::field("v", vectors->type())});
  auto batch = ::arrow::RecordBatch::Make(schema, kNumRows, {vectors});

  ::arrow::ProxyMemoryPool pool(::arrow::default_memory_pool());
  auto sink = CreateOutputStream();
  auto writer_props = WriterProperties::Builder()
                          .max_row_group_length(128)
                          ->disable_dictionary()
                          ->build();
  ASSERT_OK_AND_ASSIGN(auto writer,
                       FileWriter::Open(*schema, &pool, sink, writer_props,
                                        FiniteVectorWriterProperties(false)));
  ASSERT_OK(writer->WriteRecordBatch(*batch));
  ASSERT_OK(writer->Close());
  EXPECT_LT(pool.max_memory(), 1024 * 1024);
}

TEST(TestFiniteVectorReadWrite, UInt32ParquetV1RoundTrip) {
  const char* json = R"([{"v": [0, 4294967295]}, {"v": null}])";
  auto table = ::arrow::TableFromJSON(
      ::arrow::schema(
          {::arrow::field("v", ::arrow::fixed_size_list(::arrow::uint32(), 2))}),
      {json});
  auto props = WriterProperties::Builder().version(ParquetVersion::PARQUET_1_0)->build();
  std::shared_ptr<FileMetaData> meta;
  ASSERT_OK_AND_ASSIGN(auto actual,
                       RoundTripFiniteVector(table, /*store_schema=*/true, props, &meta));
  ASSERT_TRUE(meta->schema()
                  ->Column(0)
                  ->schema_node()
                  ->parent()
                  ->parent()
                  ->logical_type()
                  ->Equals(*LogicalType::FiniteVector(2)));
  // Parquet 1.0 stores uint32 as INT64.
  auto expected = ::arrow::TableFromJSON(
      ::arrow::schema({::arrow::field(
          "v", ::arrow::fixed_size_list(::arrow::field("element", ::arrow::int64(), true),
                                        2))}),
      {json});
  ::arrow::AssertTablesEqual(*expected, *actual, /*same_chunk_layout=*/false);
}

TEST(ArrowReadWrite, ListOfStructOfList2) {
  using ::arrow::field;
  using ::arrow::list;
  using ::arrow::struct_;

  for (const auto& list_case : kListCases) {
    auto type = list_case.type_factory(
        field("item",
              struct_({field("a", ::arrow::int16(), /*nullable=*/false),
                       field("b", list_case.type_factory(field("item", ::arrow::int64())),
                             /*nullable=*/false)}),
              /*nullable=*/false));

    const char* json = R"([
        [{"a": 123, "b": [1, 2, 3]}],
        null,
        [],
        [{"a": 456, "b": []}, {"a": 789, "b": [null]}, {"a": 876, "b": [4, 5, 6]}]])";
    auto array = ::arrow::ArrayFromJSON(type, json);
    auto table = ::arrow::Table::Make(::arrow::schema({field("root", type)}), {array});
    ArrowReaderProperties reader_props;
    reader_props.set_list_type(list_case.type_id);
    CheckSimpleRoundtrip(table, 2, default_arrow_writer_properties(), reader_props);
  }
}

TEST(ArrowReadWrite, StructOfLists) {
  using ::arrow::field;
  using ::arrow::list;

  auto type = ::arrow::struct_(
      {field("a", list(::arrow::utf8()), /*nullable=*/false),
       field("b", list(field("f", ::arrow::int64(), /*nullable=*/false)))});

  const char* json = R"([
      {"a": ["1", "2"], "b": []},
      {"a": [], "b": [3, 4, 5]},
      {"a": ["6"], "b": null},
      {"a": [null, "7"], "b": [8]}])";
  auto array = ::arrow::ArrayFromJSON(type, json);
  auto table = ::arrow::Table::Make(::arrow::schema({field("root", type)}), {array});
  CheckSimpleRoundtrip(table, 2);
}

TEST(ArrowReadWrite, ListOfStructOfLists1) {
  using ::arrow::field;
  using ::arrow::list;

  auto type = list(::arrow::struct_(
      {field("a", list(::arrow::utf8()), /*nullable=*/false),
       field("b", list(field("f", ::arrow::int64(), /*nullable=*/false)))}));

  const char* json = R"([
      [{"a": ["1", "2"], "b": []}, null],
      [],
      null,
      [null],
      [{"a": [], "b": [3, 4, 5]}, {"a": ["6"], "b": null}],
      [null, {"a": [null, "7"], "b": [8]}]])";
  auto array = ::arrow::ArrayFromJSON(type, json);
  auto table = ::arrow::Table::Make(::arrow::schema({field("root", type)}), {array});
  CheckSimpleRoundtrip(table, 2);
}

TEST(ArrowReadWrite, ListOfStructOfLists2) {
  using ::arrow::field;
  using ::arrow::list;

  auto type = list(
      field("x",
            ::arrow::struct_(
                {field("a", list(::arrow::utf8()), /*nullable=*/false),
                 field("b", list(field("f", ::arrow::int64(), /*nullable=*/false)))}),
            /*nullable=*/false));

  const char* json = R"([
      [{"a": ["1", "2"], "b": []}],
      [],
      null,
      [],
      [{"a": [], "b": [3, 4, 5]}, {"a": ["6"], "b": null}],
      [{"a": [null, "7"], "b": [8]}]])";
  auto array = ::arrow::ArrayFromJSON(type, json);
  auto table = ::arrow::Table::Make(::arrow::schema({field("root", type)}), {array});
  CheckSimpleRoundtrip(table, 2);
}

TEST(ArrowReadWrite, ListOfStructOfLists3) {
  using ::arrow::field;
  using ::arrow::list;

  auto type = list(field(
      "x",
      ::arrow::struct_({field("a", list(::arrow::utf8()), /*nullable=*/false),
                        field("b", list(field("f", ::arrow::int64(), /*nullable=*/false)),
                              /*nullable=*/false)}),
      /*nullable=*/false));

  const char* json = R"([
      [{"a": ["1", "2"], "b": []}],
      [],
      null,
      [],
      [{"a": [], "b": [3, 4, 5]}, {"a": ["6"], "b": []}],
      [{"a": [null, "7"], "b": [8]}]])";
  auto array = ::arrow::ArrayFromJSON(type, json);
  auto table = ::arrow::Table::Make(::arrow::schema({field("root", type)}), {array});
  CheckSimpleRoundtrip(table, 2);
}

TEST(TestArrowReadWrite, DictionaryColumnChunkedWrite) {
  // This is a regression test for this:
  //
  // https://issues.apache.org/jira/browse/ARROW-1938
  //
  // As of the writing of this test, columns of type
  // dictionary are written as their raw/expanded values.
  // The regression was that the whole column was being
  // written for each chunk.
  using ::arrow::ArrayFromVector;

  std::vector<std::string> values = {"first", "second", "third"};
  auto type = ::arrow::utf8();
  std::shared_ptr<Array> dict_values;
  ArrayFromVector<::arrow::StringType, std::string>(values, &dict_values);

  auto value_type = ::arrow::utf8();
  auto dict_type = ::arrow::dictionary(::arrow::int32(), value_type);

  auto f0 = field("dictionary", dict_type);
  std::vector<std::shared_ptr<::arrow::Field>> fields;
  fields.emplace_back(f0);
  auto schema = ::arrow::schema(fields);

  std::shared_ptr<Array> f0_values, f1_values;
  ArrayFromVector<::arrow::Int32Type, int32_t>({0, 1, 0, 2, 1}, &f0_values);
  ArrayFromVector<::arrow::Int32Type, int32_t>({2, 0, 1, 0, 2}, &f1_values);
  ::arrow::ArrayVector dict_arrays = {
      std::make_shared<::arrow::DictionaryArray>(dict_type, f0_values, dict_values),
      std::make_shared<::arrow::DictionaryArray>(dict_type, f1_values, dict_values)};

  std::vector<std::shared_ptr<ChunkedArray>> columns;
  columns.emplace_back(std::make_shared<ChunkedArray>(dict_arrays));

  auto table = Table::Make(schema, columns);

  std::shared_ptr<Table> result;
  ASSERT_NO_FATAL_FAILURE(DoSimpleRoundtrip(table, 1,
                                            // Just need to make sure that we make
                                            // a chunk size that is smaller than the
                                            // total number of values
                                            2, {}, &result));

  std::vector<std::string> expected_values = {"first",  "second", "first", "third",
                                              "second", "third",  "first", "second",
                                              "first",  "third"};
  columns.clear();

  std::shared_ptr<Array> expected_array;
  ArrayFromVector<::arrow::StringType, std::string>(expected_values, &expected_array);

  // The column name gets changed on output to the name of the
  // field, and it also turns into a nullable column
  columns.emplace_back(std::make_shared<ChunkedArray>(expected_array));

  schema = ::arrow::schema({::arrow::field("dictionary", ::arrow::utf8())});

  auto expected_table = Table::Make(schema, columns);

  ::arrow::AssertTablesEqual(*expected_table, *result, false);
}

TEST(TestArrowReadWrite, NonUniqueDictionaryValues) {
  // ARROW-10237
  auto dict_with_dupes = ArrayFromJSON(::arrow::utf8(), R"(["a", "a", "b"])");
  // test with all valid 4-long `indices`
  for (int i = 0; i < 4 * 4 * 4 * 4; ++i) {
    int j = i;
    ASSERT_OK_AND_ASSIGN(
        auto indices,
        ArrayFromBuilderVisitor(::arrow::int32(), 4, [&](::arrow::Int32Builder* b) {
          if (j % 4 < dict_with_dupes->length()) {
            b->UnsafeAppend(j % 4);
          } else {
            b->UnsafeAppendNull();
          }
          j /= 4;
        }));
    ASSERT_OK_AND_ASSIGN(auto plain, ::arrow::compute::Take(*dict_with_dupes, *indices));
    ASSERT_OK_AND_ASSIGN(auto encoded,
                         ::arrow::DictionaryArray::FromArrays(indices, dict_with_dupes));

    auto table = Table::Make(::arrow::schema({::arrow::field("d", encoded->type())}),
                             ::arrow::ArrayVector{encoded});

    ASSERT_OK(table->ValidateFull());

    std::shared_ptr<Table> round_tripped;
    ASSERT_NO_FATAL_FAILURE(DoSimpleRoundtrip(table, true, 20, {}, &round_tripped));

    ASSERT_OK(round_tripped->ValidateFull());
    ::arrow::AssertArraysEqual(*plain, *round_tripped->column(0)->chunk(0), true);
  }
}

TEST(TestArrowReadWrite, DictionaryIndexBitwidthRoundtrip) {
  // GH-30302: the bitwidth of Arrow dictionary indices should be preserved
  for (const auto& index_type :
       {::arrow::int8(), ::arrow::int16(), ::arrow::int32(), ::arrow::int64()}) {
    ARROW_SCOPED_TRACE("index_type = ", *index_type);
    auto dict_type = ::arrow::dictionary(index_type, ::arrow::utf8());
    auto schema = ::arrow::schema({field("dictionary", dict_type)});

    ::arrow::ArrayVector dict_arrays = {
        DictArrayFromJSON(dict_type, R"([0, 1, 0, 2, 1])",
                          R"(["first", "second", "third"])"),
        DictArrayFromJSON(dict_type, R"([2, 0, 1, 0, 2])",
                          R"(["first", "second", "third"])"),
    };
    auto table = Table::Make(schema, {std::make_shared<ChunkedArray>(dict_arrays)});
    auto arrow_writer_props =
        parquet::ArrowWriterProperties::Builder().store_schema()->build();

    CheckSimpleRoundtrip(table, table->num_rows(), arrow_writer_props);
  }
}

TEST(TestArrowWrite, CheckChunkSize) {
  const int num_columns = 2;
  const int num_rows = 128;
  const int64_t chunk_size = 0;  // note the chunk_size is 0
  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(MakeDoubleTable(num_columns, num_rows, 1, &table));

  auto sink = CreateOutputStream();

  ASSERT_RAISES(Invalid,
                WriteTable(*table, ::arrow::default_memory_pool(), sink, chunk_size));
}

void CheckWritingNonNullableColumnWithNulls(std::shared_ptr<::arrow::Field> field,
                                            std::string json_batch) {
  ARROW_SCOPED_TRACE("field = ", field, ", json_batch = ", json_batch);
  auto schema = ::arrow::schema({field});
  auto table = ::arrow::TableFromJSON(schema, {json_batch});
  auto sink = CreateOutputStream();
  EXPECT_RAISES_WITH_MESSAGE_THAT(
      Invalid, ::testing::HasSubstr("is declared non-nullable but contains nulls"),
      WriteTable(*table, ::arrow::default_memory_pool(), sink));
}

TEST(TestArrowWrite, InvalidSchema) {
  // GH-41667: nulls in non-nullable column
  CheckWritingNonNullableColumnWithNulls(
      ::arrow::field("a", ::arrow::int32(), /*nullable=*/false),
      R"([{"a": 456}, {"a": null}])");
  CheckWritingNonNullableColumnWithNulls(
      ::arrow::field("a", ::arrow::utf8(), /*nullable=*/false),
      R"([{"a": "foo"}, {"a": null}])");
  CheckWritingNonNullableColumnWithNulls(
      ::arrow::field("a", ::arrow::list(::arrow::field("item", ::arrow::int32(),
                                                       /*nullable=*/false))),
      R"([{"a": null}, {"a": []}, {"a": [42, null]}])");
}

void DoNestedValidate(const std::shared_ptr<::arrow::DataType>& inner_type,
                      const std::shared_ptr<::arrow::Field>& outer_field,
                      const std::shared_ptr<Buffer>& buffer,
                      const std::shared_ptr<::arrow::Table>& table) {
  std::unique_ptr<FileReader> reader;
  FileReaderBuilder reader_builder;
  ASSERT_OK(reader_builder.Open(std::make_shared<BufferReader>(buffer)));
  ASSERT_OK(reader_builder.Build(&reader));
  ARROW_SCOPED_TRACE("Parquet schema: ",
                     reader->parquet_reader()->metadata()->schema()->ToString());
  ASSERT_OK_AND_ASSIGN(auto result, reader->ReadTable());

  if (inner_type->id() == ::arrow::Type::DATE64 ||
      inner_type->id() == ::arrow::Type::TIMESTAMP ||
      inner_type->Equals(*::arrow::time32(::arrow::TimeUnit::SECOND))) {
    // Encoding is different when written out, cast back
    ASSERT_OK_AND_ASSIGN(auto casted_array,
                         ::arrow::compute::Cast(result->column(0), outer_field->type()));
    result = ::arrow::Table::Make(::arrow::schema({outer_field}),
                                  {casted_array.chunked_array()});
  }

  ASSERT_OK(result->ValidateFull());
  ASSERT_NO_FATAL_FAILURE(::arrow::AssertTablesEqual(*table, *result, false));
  // Ensure inner array has no nulls
  for (const auto& chunk : result->column(0)->chunks()) {
    const auto& arr = checked_cast<const ::arrow::StructArray&>(*chunk);
    const auto inner_arr = arr.field(0);
    ASSERT_EQ(inner_arr->null_count(), 0) << inner_arr->ToString();
  }
}

void DoNestedRequiredRoundtrip(
    const std::shared_ptr<::arrow::DataType>& inner_type,
    const std::shared_ptr<WriterProperties>& writer_properties,
    const std::shared_ptr<ArrowWriterProperties>& arrow_writer_properties) {
  // Test ARROW-15961/ARROW-16116
  ARROW_SCOPED_TRACE("Type: ", inner_type->ToString());
  std::shared_ptr<::arrow::KeyValueMetadata> metadata;
  if (inner_type->id() != ::arrow::Type::DICTIONARY) {
    metadata = ::arrow::key_value_metadata({{"min", "0"}, {"max", "127"}});
  }
  auto inner_field =
      ::arrow::field("inner", inner_type, /*nullable=*/false, std::move(metadata));
  auto type = ::arrow::struct_({inner_field});
  auto field = ::arrow::field("outer", type, /*nullable=*/true);

  auto gen = ::arrow::random::RandomArrayGenerator(/*seed=*/42);
  auto inner = gen.ArrayOf(*inner_field, /*size=*/4);
  ASSERT_EQ(inner->null_count(), 0) << inner->ToString();

  ::arrow::TypedBufferBuilder<bool> bitmap_builder;
  ASSERT_OK(bitmap_builder.Append(2, false));
  ASSERT_OK(bitmap_builder.Append(2, true));
  ASSERT_OK_AND_ASSIGN(auto null_bitmap, bitmap_builder.Finish());
  ASSERT_OK_AND_ASSIGN(auto array,
                       ::arrow::StructArray::Make({inner}, {inner_field}, null_bitmap));
  auto table = ::arrow::Table::Make(::arrow::schema({field}), {array});
  ASSERT_OK(table->ValidateFull());

  auto sink = CreateOutputStream();
  ASSERT_OK_NO_THROW(WriteTable(*table, ::arrow::default_memory_pool(), sink,
                                /*row_group_size=*/4, writer_properties,
                                arrow_writer_properties));
  ASSERT_OK_AND_ASSIGN(auto buffer, sink->Finish());
  ASSERT_NO_FATAL_FAILURE(DoNestedValidate(inner_type, field, buffer, table));
}

TEST(ArrowReadWrite, NestedRequiredOuterOptional) {
  std::vector<std::shared_ptr<DataType>> types = ::arrow::PrimitiveTypes();
  types.insert(types.end(), ::arrow::TemporalTypes().begin(),
               ::arrow::TemporalTypes().end());
  types.push_back(::arrow::duration(::arrow::TimeUnit::SECOND));
  types.push_back(::arrow::duration(::arrow::TimeUnit::MILLI));
  types.push_back(::arrow::duration(::arrow::TimeUnit::MICRO));
  types.push_back(::arrow::duration(::arrow::TimeUnit::NANO));
  types.push_back(::arrow::decimal128(3, 2));
  types.push_back(::arrow::decimal256(3, 2));
  types.push_back(::arrow::fixed_size_binary(4));
  // Note large variants of types appear to get converted back to regular on read
  types.push_back(::arrow::dictionary(::arrow::int32(), ::arrow::binary()));
  types.push_back(::arrow::dictionary(::arrow::int32(), ::arrow::utf8()));

  for (const auto& inner_type : types) {
    if (inner_type->id() == ::arrow::Type::NA) continue;
    if (inner_type->id() == ::arrow::Type::BINARY_VIEW) continue;
    if (inner_type->id() == ::arrow::Type::STRING_VIEW) continue;

    auto writer_props = WriterProperties::Builder();
    auto arrow_writer_props = ArrowWriterProperties::Builder();
    arrow_writer_props.store_schema();
    if (inner_type->id() == ::arrow::Type::UINT32) {
      writer_props.version(ParquetVersion::PARQUET_2_6);
    } else if (inner_type->id() == ::arrow::Type::TIMESTAMP) {
      // By default ns is coerced to us, override that
      ::arrow::TimeUnit::type unit =
          checked_cast<const ::arrow::TimestampType&>(*inner_type).unit();
      if (unit == ::arrow::TimeUnit::NANO) {
        writer_props.version(ParquetVersion::PARQUET_2_6);
        arrow_writer_props.coerce_timestamps(unit);
      }
    }
    ASSERT_NO_FATAL_FAILURE(DoNestedRequiredRoundtrip(inner_type, writer_props.build(),
                                                      arrow_writer_props.build()));

    if (inner_type->id() == ::arrow::Type::TIMESTAMP) {
      ARROW_SCOPED_TRACE("enable_deprecated_int96_timestamps = true");
      arrow_writer_props.enable_deprecated_int96_timestamps();
      ASSERT_NO_FATAL_FAILURE(DoNestedRequiredRoundtrip(inner_type, writer_props.build(),
                                                        arrow_writer_props.build()));
    }
  }
  // NOTE: read_dictionary option only applies to top-level columns,
  // so we don't address that path here
}

TEST(ArrowReadWrite, NestedRequiredOuterOptionalDecimal) {
  // Manually construct files to test decimals encoded as variable-length byte array
  ::arrow::TypedBufferBuilder<bool> bitmap_builder;
  ASSERT_OK(bitmap_builder.Append(2, false));
  ASSERT_OK(bitmap_builder.Append(2, true));
  ASSERT_OK_AND_ASSIGN(auto null_bitmap, bitmap_builder.Finish());

  const std::vector<int16_t> def_levels = {0, 0, 1, 1};
  const std::vector<ByteArray> byte_arrays = {
      ByteArray("\x01\xe2\x40"),  // 123456
      ByteArray("\x0f\x12\x06"),  // 987654
  };
  const std::vector<int32_t> int32_values = {123456, 987654};
  const std::vector<int64_t> int64_values = {123456, 987654};

  const auto inner_type = ::arrow::decimal128(6, 3);
  auto inner_field = ::arrow::field("inner", inner_type, /*nullable=*/false);
  auto type = ::arrow::struct_({inner_field});
  auto field = ::arrow::field("outer", type, /*nullable=*/true);
  auto inner =
      ArrayFromJSON(inner_type, R"(["000.000", "000.000", "123.456", "987.654"])");
  ASSERT_OK_AND_ASSIGN(auto array,
                       ::arrow::StructArray::Make({inner}, {inner_field}, null_bitmap));
  auto table = ::arrow::Table::Make(::arrow::schema({field}), {array});

  for (const auto& encoding : {Type::BYTE_ARRAY, Type::INT32, Type::INT64}) {
    // Manually write out file based on encoding type
    ARROW_SCOPED_TRACE("Encoding decimals as ", encoding);
    auto parquet_schema = GroupNode::Make(
        "schema", Repetition::REQUIRED,
        {GroupNode::Make("outer", Repetition::OPTIONAL,
                         {
                             PrimitiveNode::Make("inner", Repetition::REQUIRED,
                                                 LogicalType::Decimal(6, 3), encoding),
                         })});

    auto sink = CreateOutputStream();
    auto file_writer =
        ParquetFileWriter::Open(sink, checked_pointer_cast<GroupNode>(parquet_schema));
    auto column_writer = file_writer->AppendRowGroup()->NextColumn();
    ARROW_SCOPED_TRACE("Column descriptor: ", column_writer->descr()->ToString());

    switch (encoding) {
      case Type::BYTE_ARRAY: {
        auto typed_writer =
            checked_cast<TypedColumnWriter<ByteArrayType>*>(column_writer);
        typed_writer->WriteBatch(4, def_levels.data(), /*rep_levels=*/nullptr,
                                 byte_arrays.data());
        break;
      }
      case Type::INT32: {
        auto typed_writer = checked_cast<Int32Writer*>(column_writer);
        typed_writer->WriteBatch(4, def_levels.data(), /*rep_levels=*/nullptr,
                                 int32_values.data());
        break;
      }
      case Type::INT64: {
        auto typed_writer = checked_cast<Int64Writer*>(column_writer);
        typed_writer->WriteBatch(4, def_levels.data(), /*rep_levels=*/nullptr,
                                 int64_values.data());
        break;
      }
      default:
        FAIL() << "Invalid encoding";
        return;
    }

    column_writer->Close();
    file_writer->Close();

    ASSERT_OK_AND_ASSIGN(auto buffer, sink->Finish());
    ASSERT_NO_FATAL_FAILURE(DoNestedValidate(inner_type, field, buffer, table));
  }
}

TEST(ArrowReadWrite, Decimal256AsInt) {
  using ::arrow::Decimal256;
  using ::arrow::field;

  auto type = ::arrow::decimal256(8, 4);

  const char* json = R"(["1.0000", null, "-1.2345", "-1000.5678",
                         "-9999.9999", "9999.9999"])";
  auto array = ::arrow::ArrayFromJSON(type, json);
  auto table = ::arrow::Table::Make(::arrow::schema({field("root", type)}), {array});

  parquet::WriterProperties::Builder builder;
  // Allow small decimals to be stored as int32 or int64.
  auto writer_properties = builder.enable_store_decimal_as_integer()->build();
  auto props_store_schema = ArrowWriterProperties::Builder().store_schema()->build();

  CheckConfiguredRoundtrip(table, table, writer_properties, props_store_schema);
}

class TestNestedSchemaRead : public ::testing::TestWithParam<Repetition::type> {
 protected:
  // make it *3 to make it easily divisible by 3
  const int NUM_SIMPLE_TEST_ROWS = SMALL_SIZE * 3;
  std::shared_ptr<::arrow::Int32Array> values_array_ = nullptr;

  void InitReader() {
    ASSERT_OK_AND_ASSIGN(auto buffer, nested_parquet_->Finish());
    ASSERT_OK_AND_ASSIGN(reader_, OpenFile(std::make_shared<BufferReader>(buffer),
                                           ::arrow::default_memory_pool()));
  }

  void InitNewParquetFile(const std::shared_ptr<GroupNode>& schema, int num_rows) {
    nested_parquet_ = CreateOutputStream();

    writer_ = parquet::ParquetFileWriter::Open(nested_parquet_, schema,
                                               default_writer_properties());
    row_group_writer_ = writer_->AppendRowGroup();
  }

  void FinalizeParquetFile() {
    row_group_writer_->Close();
    writer_->Close();
  }

  void MakeValues(int num_rows) {
    std::shared_ptr<Array> arr;
    ASSERT_OK(NullableArray<::arrow::Int32Type>(num_rows, 0, kDefaultSeed, &arr));
    values_array_ = std::dynamic_pointer_cast<::arrow::Int32Array>(arr);
  }

  void WriteColumnData(size_t num_rows, int16_t* def_levels, int16_t* rep_levels,
                       int32_t* values) {
    auto typed_writer =
        static_cast<TypedColumnWriter<Int32Type>*>(row_group_writer_->NextColumn());
    typed_writer->WriteBatch(num_rows, def_levels, rep_levels, values);
  }

  void ValidateArray(const Array& array, size_t expected_nulls) {
    ASSERT_EQ(array.length(), values_array_->length());
    ASSERT_EQ(array.null_count(), expected_nulls);
    // Also independently count the nulls
    auto local_null_count = 0;
    for (int i = 0; i < array.length(); i++) {
      if (array.IsNull(i)) {
        local_null_count++;
      }
    }
    ASSERT_EQ(local_null_count, expected_nulls);
    ASSERT_OK(array.ValidateFull());
  }

  void ValidateColumnArray(const ::arrow::Int32Array& array, size_t expected_nulls) {
    ValidateArray(array, expected_nulls);
    int j = 0;
    for (int i = 0; i < values_array_->length(); i++) {
      if (array.IsNull(i)) {
        continue;
      }
      ASSERT_EQ(array.Value(i), values_array_->Value(j));
      j++;
    }
  }

  void ValidateTableArrayTypes(const Table& table) {
    for (int i = 0; i < table.num_columns(); i++) {
      const std::shared_ptr<::arrow::Field> schema_field = table.schema()->field(i);
      const std::shared_ptr<ChunkedArray> column = table.column(i);
      // Compare with the array type
      ASSERT_TRUE(schema_field->type()->Equals(column->chunk(0)->type()));
    }
  }

  // A parquet with a simple nested schema
  void CreateSimpleNestedParquet(Repetition::type struct_repetition) {
    std::vector<NodePtr> parquet_fields;
    // TODO(itaiin): We are using parquet low-level file api to create the nested parquet
    // this needs to change when a nested writes are implemented

    // create the schema:
    // <struct_repetition> group group1 {
    //   required int32 leaf1;
    //   optional int32 leaf2;
    // }
    // required int32 leaf3;

    parquet_fields.push_back(GroupNode::Make(
        "group1", struct_repetition,
        {PrimitiveNode::Make("leaf1", Repetition::REQUIRED, ParquetType::INT32),
         PrimitiveNode::Make("leaf2", Repetition::OPTIONAL, ParquetType::INT32)}));
    parquet_fields.push_back(
        PrimitiveNode::Make("leaf3", Repetition::REQUIRED, ParquetType::INT32));

    auto schema_node = GroupNode::Make("schema", Repetition::REQUIRED, parquet_fields);

    // Create definition levels for the different columns that contain interleaved
    // nulls and values at all nesting levels

    //  definition levels for optional fields
    std::vector<int16_t> leaf1_def_levels(NUM_SIMPLE_TEST_ROWS);
    std::vector<int16_t> leaf2_def_levels(NUM_SIMPLE_TEST_ROWS);
    std::vector<int16_t> leaf3_def_levels(NUM_SIMPLE_TEST_ROWS);
    for (int i = 0; i < NUM_SIMPLE_TEST_ROWS; i++) {
      // leaf1 is required within the optional group1, so it is only null
      // when the group is null
      leaf1_def_levels[i] = (i % 3 == 0) ? 0 : 1;
      // leaf2 is optional, can be null in the primitive (def-level 1) or
      // struct level (def-level 0)
      leaf2_def_levels[i] = static_cast<int16_t>(i % 3);
      // leaf3 is required
      leaf3_def_levels[i] = 0;
    }

    std::vector<int16_t> rep_levels(NUM_SIMPLE_TEST_ROWS, 0);

    // Produce values for the columns
    MakeValues(NUM_SIMPLE_TEST_ROWS);
    int32_t* values = reinterpret_cast<int32_t*>(values_array_->values()->mutable_data());

    // Create the actual parquet file
    InitNewParquetFile(std::static_pointer_cast<GroupNode>(schema_node),
                       NUM_SIMPLE_TEST_ROWS);

    // leaf1 column
    WriteColumnData(NUM_SIMPLE_TEST_ROWS, leaf1_def_levels.data(), rep_levels.data(),
                    values);
    // leaf2 column
    WriteColumnData(NUM_SIMPLE_TEST_ROWS, leaf2_def_levels.data(), rep_levels.data(),
                    values);
    // leaf3 column
    WriteColumnData(NUM_SIMPLE_TEST_ROWS, leaf3_def_levels.data(), rep_levels.data(),
                    values);

    FinalizeParquetFile();
    InitReader();
  }

  NodePtr CreateSingleTypedNestedGroup(int index, int depth, int num_children,
                                       Repetition::type node_repetition,
                                       ParquetType::type leaf_type) {
    std::vector<NodePtr> children;

    for (int i = 0; i < num_children; i++) {
      if (depth <= 1) {
        children.push_back(PrimitiveNode::Make("leaf", node_repetition, leaf_type));
      } else {
        children.push_back(CreateSingleTypedNestedGroup(i, depth - 1, num_children,
                                                        node_repetition, leaf_type));
      }
    }

    std::stringstream ss;
    ss << "group-" << depth << "-" << index;
    return NodePtr(GroupNode::Make(ss.str(), node_repetition, children));
  }

  // A deeply nested schema
  void CreateMultiLevelNestedParquet(int num_trees, int tree_depth, int num_children,
                                     int num_rows, Repetition::type node_repetition) {
    // Create the schema
    std::vector<NodePtr> parquet_fields;
    for (int i = 0; i < num_trees; i++) {
      parquet_fields.push_back(CreateSingleTypedNestedGroup(
          i, tree_depth, num_children, node_repetition, ParquetType::INT32));
    }
    auto schema_node = GroupNode::Make("schema", Repetition::REQUIRED, parquet_fields);

    int num_columns = num_trees * static_cast<int>((std::pow(num_children, tree_depth)));

    std::vector<int16_t> def_levels;
    std::vector<int16_t> rep_levels;

    int num_levels = 0;
    while (num_levels < num_rows) {
      if (node_repetition == Repetition::REQUIRED) {
        def_levels.push_back(0);  // all are required
      } else {
        int16_t level = static_cast<int16_t>(num_levels % (tree_depth + 2));
        def_levels.push_back(level);  // all are optional
      }
      rep_levels.push_back(0);  // none is repeated
      ++num_levels;
    }

    // Produce values for the columns
    MakeValues(num_rows);
    int32_t* values = reinterpret_cast<int32_t*>(values_array_->values()->mutable_data());

    // Create the actual parquet file
    InitNewParquetFile(std::static_pointer_cast<GroupNode>(schema_node), num_rows);

    for (int i = 0; i < num_columns; i++) {
      WriteColumnData(num_rows, def_levels.data(), rep_levels.data(), values);
    }
    FinalizeParquetFile();
    InitReader();
  }

  class DeepParquetTestVisitor : public ArrayVisitor {
   public:
    DeepParquetTestVisitor(Repetition::type node_repetition,
                           std::shared_ptr<::arrow::Int32Array> expected)
        : node_repetition_(node_repetition), expected_(expected) {}

    Status Validate(std::shared_ptr<Array> tree) { return tree->Accept(this); }

    virtual Status Visit(const ::arrow::Int32Array& array) {
      if (node_repetition_ == Repetition::REQUIRED) {
        if (!array.Equals(expected_)) {
          return Status::Invalid("leaf array data mismatch");
        }
      } else if (node_repetition_ == Repetition::OPTIONAL) {
        if (array.length() != expected_->length()) {
          return Status::Invalid("Bad leaf array length");
        }
        // expect only 1 value every `depth` row
        if (array.null_count() != SMALL_SIZE) {
          return Status::Invalid("Unexpected null count");
        }
      } else {
        return Status::NotImplemented("Unsupported repetition");
      }
      return Status::OK();
    }

    virtual Status Visit(const ::arrow::StructArray& array) {
      for (int32_t i = 0; i < array.num_fields(); ++i) {
        auto child = array.field(i);
        if (node_repetition_ == Repetition::REQUIRED) {
          RETURN_NOT_OK(child->Accept(this));
        } else if (node_repetition_ == Repetition::OPTIONAL) {
          // Null count Must be a multiple of SMALL_SIZE
          if (array.null_count() % SMALL_SIZE != 0) {
            return Status::Invalid("Unexpected struct null count");
          }
        } else {
          return Status::NotImplemented("Unsupported repetition");
        }
      }
      return Status::OK();
    }

   private:
    Repetition::type node_repetition_;
    std::shared_ptr<::arrow::Int32Array> expected_;
  };

  std::shared_ptr<::arrow::io::BufferOutputStream> nested_parquet_;
  std::unique_ptr<FileReader> reader_;
  std::unique_ptr<ParquetFileWriter> writer_;
  RowGroupWriter* row_group_writer_;
};

TEST_F(TestNestedSchemaRead, ReadIntoTableFull) {
  ASSERT_NO_FATAL_FAILURE(CreateSimpleNestedParquet(Repetition::OPTIONAL));

  ASSERT_OK_AND_ASSIGN(auto table, reader_->ReadTable());
  ASSERT_EQ(table->num_rows(), NUM_SIMPLE_TEST_ROWS);
  ASSERT_EQ(table->num_columns(), 2);
  ASSERT_EQ(table->schema()->field(0)->type()->num_fields(), 2);
  ASSERT_NO_FATAL_FAILURE(ValidateTableArrayTypes(*table));

  auto struct_field_array =
      std::static_pointer_cast<::arrow::StructArray>(table->column(0)->chunk(0));
  auto leaf1_array =
      std::static_pointer_cast<::arrow::Int32Array>(struct_field_array->field(0));
  auto leaf2_array =
      std::static_pointer_cast<::arrow::Int32Array>(struct_field_array->field(1));
  auto leaf3_array =
      std::static_pointer_cast<::arrow::Int32Array>(table->column(1)->chunk(0));

  // validate struct and leaf arrays

  // validate struct array
  ASSERT_NO_FATAL_FAILURE(ValidateArray(*struct_field_array, NUM_SIMPLE_TEST_ROWS / 3));
  // validate leaf1
  ASSERT_NO_FATAL_FAILURE(ValidateArray(*leaf1_array, /*expected_nulls=*/0));
  // Validate values manually here. The child array is non-nullable,
  // but Parquet does not store null values, so we need to account for
  // the struct's validity bitmap.
  {
    int j = 0;
    for (int i = 0; i < values_array_->length(); i++) {
      if (struct_field_array->IsNull(i)) continue;
      ASSERT_EQ(leaf1_array->Value(i), values_array_->Value(j++));
    }
  }
  // validate leaf2
  ASSERT_NO_FATAL_FAILURE(
      ValidateColumnArray(*leaf2_array, NUM_SIMPLE_TEST_ROWS * 2 / 3));
  // validate leaf3
  ASSERT_NO_FATAL_FAILURE(ValidateColumnArray(*leaf3_array, 0));
}

TEST_F(TestNestedSchemaRead, ReadTablePartial) {
  ASSERT_NO_FATAL_FAILURE(CreateSimpleNestedParquet(Repetition::OPTIONAL));
  std::shared_ptr<Table> table;

  // columns: {group1.leaf1, leaf3}
  ASSERT_OK_AND_ASSIGN(table, reader_->ReadTable({0, 2}));
  ASSERT_EQ(table->num_rows(), NUM_SIMPLE_TEST_ROWS);
  ASSERT_EQ(table->num_columns(), 2);
  ASSERT_EQ(table->schema()->field(0)->name(), "group1");
  ASSERT_EQ(table->schema()->field(1)->name(), "leaf3");
  ASSERT_EQ(table->schema()->field(0)->type()->num_fields(), 1);
  ASSERT_NO_FATAL_FAILURE(ValidateTableArrayTypes(*table));

  // columns: {group1.leaf1, leaf3}
  ASSERT_OK_AND_ASSIGN(table, reader_->ReadRowGroup(0, {0, 2}));
  ASSERT_EQ(table->num_rows(), NUM_SIMPLE_TEST_ROWS);
  ASSERT_EQ(table->num_columns(), 2);
  ASSERT_EQ(table->schema()->field(0)->name(), "group1");
  ASSERT_EQ(table->schema()->field(1)->name(), "leaf3");
  ASSERT_EQ(table->schema()->field(0)->type()->num_fields(), 1);
  ASSERT_NO_FATAL_FAILURE(ValidateTableArrayTypes(*table));

  // columns: {group1.leaf1, group1.leaf2}
  ASSERT_OK_AND_ASSIGN(table, reader_->ReadTable({0, 1}));
  ASSERT_EQ(table->num_rows(), NUM_SIMPLE_TEST_ROWS);
  ASSERT_EQ(table->num_columns(), 1);
  ASSERT_EQ(table->schema()->field(0)->name(), "group1");
  ASSERT_EQ(table->schema()->field(0)->type()->num_fields(), 2);
  ASSERT_NO_FATAL_FAILURE(ValidateTableArrayTypes(*table));

  // columns: {leaf3}
  ASSERT_OK_AND_ASSIGN(table, reader_->ReadTable({2}));
  ASSERT_EQ(table->num_rows(), NUM_SIMPLE_TEST_ROWS);
  ASSERT_EQ(table->num_columns(), 1);
  ASSERT_EQ(table->schema()->field(0)->name(), "leaf3");
  ASSERT_EQ(table->schema()->field(0)->type()->num_fields(), 0);
  ASSERT_NO_FATAL_FAILURE(ValidateTableArrayTypes(*table));

  // Test with different ordering
  ASSERT_OK_AND_ASSIGN(table, reader_->ReadTable({2, 0}));
  ASSERT_EQ(table->num_rows(), NUM_SIMPLE_TEST_ROWS);
  ASSERT_EQ(table->num_columns(), 2);
  ASSERT_EQ(table->schema()->field(0)->name(), "leaf3");
  ASSERT_EQ(table->schema()->field(1)->name(), "group1");
  ASSERT_EQ(table->schema()->field(1)->type()->num_fields(), 1);
  ASSERT_NO_FATAL_FAILURE(ValidateTableArrayTypes(*table));
}

TEST_P(TestNestedSchemaRead, DeepNestedSchemaRead) {
#ifdef PARQUET_VALGRIND
  const int num_trees = 3;
  const int depth = 3;
#else
  const int num_trees = 2;
  const int depth = 2;
#endif
  const int num_children = 3;
  int num_rows = SMALL_SIZE * (depth + 2);
  ASSERT_NO_FATAL_FAILURE(CreateMultiLevelNestedParquet(num_trees, depth, num_children,
                                                        num_rows, GetParam()));
  ASSERT_OK_AND_ASSIGN(auto table, reader_->ReadTable());
  ASSERT_EQ(table->num_columns(), num_trees);
  ASSERT_EQ(table->num_rows(), num_rows);

  DeepParquetTestVisitor visitor(GetParam(), values_array_);
  for (int i = 0; i < table->num_columns(); i++) {
    auto tree = table->column(i)->chunk(0);
    ASSERT_OK_NO_THROW(visitor.Validate(tree));
  }
}

INSTANTIATE_TEST_SUITE_P(Repetition_type, TestNestedSchemaRead,
                         ::testing::Values(Repetition::REQUIRED, Repetition::OPTIONAL));

TEST(TestImpalaConversion, ArrowTimestampToImpalaTimestamp) {
  std::vector<std::pair<int64_t, Int96>> test_cases = {
      // June 20, 2017 16:32:56 and 123456789 nanoseconds
      {INT64_C(1497976376123456789),
       {{UINT32_C(632093973), UINT32_C(13871), UINT32_C(2457925)}}},
      // January 1, 1970 00:00:00 and 000000000 nanoseconds
      {INT64_C(0), {{UINT32_C(0), UINT32_C(0), UINT32_C(2440588)}}},
      // December 31, 1969 23:59:59 and 999999000 nanoseconds
      {INT64_C(-1000), {{UINT32_C(2437872664), UINT32_C(20116), UINT32_C(2440587)}}},
      // December 31, 1969 00:00:00 and 000000000 nanoseconds
      {INT64_C(-86400000000000), {{UINT32_C(0), UINT32_C(0), UINT32_C(2440587)}}},
      // January 1, 1970 00:00:00 and 000001000 nanoseconds
      {INT64_C(1000), {{UINT32_C(1000), UINT32_C(0), UINT32_C(2440588)}}},
      // January 2, 1970 00:00:00 and 000000000 nanoseconds
      {INT64_C(86400000000000), {{UINT32_C(0), UINT32_C(0), UINT32_C(2440589)}}},
  };

  for (auto& [timestamp, impala_timestamp] : test_cases) {
    ASSERT_EQ(timestamp, ::parquet::Int96GetNanoSeconds(impala_timestamp));

    Int96 calculated;
    ::parquet::internal::NanosecondsToImpalaTimestamp(timestamp, &calculated);
    ASSERT_EQ(impala_timestamp, calculated);
  }
}

void TryReadDataFile(const std::string& path,
                     ::arrow::StatusCode expected_code = ::arrow::StatusCode::OK,
                     const std::string& expected_message = "") {
  auto pool = ::arrow::default_memory_pool();

  Status s;
  auto reader_result = FileReader::Make(pool, ParquetFileReader::OpenFile(path, false));
  if (reader_result.ok()) {
    auto table_result = (*reader_result)->ReadTable();
    s = table_result.status();
  } else {
    s = reader_result.status();
  }

  ASSERT_EQ(s.code(), expected_code)
      << "Expected reading file to return " << arrow::Status::CodeAsString(expected_code)
      << ", but got " << s.ToString();

  if (!expected_message.empty()) {
    ASSERT_EQ(s.message().find(expected_message), 0)
        << "Expected an error message beginning with '" << expected_message
        << "', but got '" << s.message() << "'";
  }
}

TEST(TestArrowReaderAdHoc, Int96BadMemoryAccess) {
  // PARQUET-995
  TryReadDataFile(test::get_data_file("alltypes_plain.parquet"));
}

TEST(TestArrowReaderAdHoc, CorruptedSchema) {
  // PARQUET-1481
  auto path = test::get_data_file("PARQUET-1481.parquet", /*is_good=*/false);
  TryReadDataFile(path, ::arrow::StatusCode::IOError);
}

TEST(TestArrowReaderAdHoc, InvalidRepetitionLevels) {
  // GH-45185 - Repetition levels start with 1 instead of 0
  auto path = test::get_data_file("ARROW-GH-45185.parquet", /*is_good=*/false);
  TryReadDataFile(path, ::arrow::StatusCode::IOError,
                  "The repetition level at the start of a record must be 0 but got 1");
}

TEST(TestArrowReaderAdHoc, LARGE_MEMORY_TEST(LargeStringColumn)) {
  // ARROW-3762
  ::arrow::StringBuilder builder;
  int64_t length = 1 << 30;
  ASSERT_OK(builder.Resize(length));
  ASSERT_OK(builder.ReserveData(length));
  for (int64_t i = 0; i < length; ++i) {
    builder.UnsafeAppend("1", 1);
  }
  std::shared_ptr<Array> array;
  ASSERT_OK(builder.Finish(&array));
  auto table =
      Table::Make(::arrow::schema({::arrow::field("x", ::arrow::utf8())}), {array});
  std::shared_ptr<SchemaDescriptor> schm;
  ASSERT_OK_NO_THROW(
      ToParquetSchema(table->schema().get(), *default_writer_properties(), &schm));

  auto sink = CreateOutputStream();

  auto schm_node = std::static_pointer_cast<GroupNode>(
      GroupNode::Make("schema", Repetition::REQUIRED, {schm->group_node()->field(0)}));

  auto writer = ParquetFileWriter::Open(sink, schm_node);

  std::unique_ptr<FileWriter> arrow_writer;
  ASSERT_OK_NO_THROW(FileWriter::Make(::arrow::default_memory_pool(), std::move(writer),
                                      table->schema(), default_arrow_writer_properties(),
                                      &arrow_writer));
  for (int i : {0, 1}) {
    ASSERT_OK_NO_THROW(arrow_writer->WriteTable(*table, table->num_rows())) << i;
  }
  ASSERT_OK_NO_THROW(arrow_writer->Close());

  ASSERT_OK_AND_ASSIGN(auto tables_buffer, sink->Finish());

  // drop to save memory
  table.reset();
  array.reset();

  auto reader = ParquetFileReader::Open(std::make_shared<BufferReader>(tables_buffer));
  ASSERT_OK_AND_ASSIGN(auto arrow_reader,
                       FileReader::Make(default_memory_pool(), std::move(reader)));
  ASSERT_OK_AND_ASSIGN(table, arrow_reader->ReadTable());
  ASSERT_OK(table->ValidateFull());

  // ARROW-9297: ensure RecordBatchReader also works
  reader = ParquetFileReader::Open(std::make_shared<BufferReader>(tables_buffer));
  ASSERT_OK_AND_ASSIGN(arrow_reader,
                       FileReader::Make(default_memory_pool(), std::move(reader)));
  ASSERT_OK_AND_ASSIGN(auto batch_reader, arrow_reader->GetRecordBatchReader());
  ASSERT_OK_AND_ASSIGN(auto batched_table,
                       ::arrow::Table::FromRecordBatchReader(batch_reader.get()));

  ASSERT_OK(batched_table->ValidateFull());
  AssertTablesEqual(*table, *batched_table, /*same_chunk_layout=*/false);
}

TEST(TestArrowReaderAdHoc, HandleDictPageOffsetZero) {
#ifndef ARROW_WITH_SNAPPY
  GTEST_SKIP() << "Test requires Snappy compression";
#endif
  // PARQUET-1402: parquet-mr writes files this way which tripped up
  // some business logic
  TryReadDataFile(test::get_data_file("dict-page-offset-zero.parquet"));
}

TEST(TestArrowReaderAdHoc, WriteBatchedNestedNullableStringColumn) {
  // ARROW-10493
  std::vector<std::shared_ptr<::arrow::Field>> fields{
      ::arrow::field("s", ::arrow::utf8(), /*nullable=*/true),
      ::arrow::field("d", ::arrow::decimal128(4, 2), /*nullable=*/true),
      ::arrow::field("b", ::arrow::boolean(), /*nullable=*/true),
      ::arrow::field("i8", ::arrow::int8(), /*nullable=*/true),
      ::arrow::field("i64", ::arrow::int64(), /*nullable=*/true)};
  auto type = ::arrow::struct_(fields);
  auto outer_array = ::arrow::ArrayFromJSON(
      type,
      R"([{"s": "abc", "d": "1.23", "b": true, "i8": 10, "i64": 11 },
          {"s": "de", "d": "3.45", "b": true, "i8": 12, "i64": 13 },
          {"s": "fghi", "d": "6.78", "b": false, "i8": 14, "i64": 15 },
          {},
          {"s": "jklmo", "d": "9.10", "b": true, "i8": 16, "i64": 17 },
          null,
          {"s": "p", "d": "11.12", "b": false, "i8": 18, "i64": 19 },
          {"s": "qrst", "d": "13.14", "b": false, "i8": 20, "i64": 21 },
          {},
          {"s": "uvw", "d": "15.16", "b": true, "i8": 22, "i64": 23 },
          {"s": "x", "d": "17.18", "b": false, "i8": 24, "i64": 25 },
          {},
          null])");

  auto expected = Table::Make(
      ::arrow::schema({::arrow::field("outer", type, /*nullable=*/true)}), {outer_array});

  auto write_props = WriterProperties::Builder().write_batch_size(4)->build();

  std::shared_ptr<Table> actual;
  DoRoundtrip(expected, /*row_group_size=*/outer_array->length(), &actual, write_props);
  ::arrow::AssertTablesEqual(*expected, *actual, /*same_chunk_layout=*/false);
}

TEST(TestArrowReaderAdHoc, OldDataPageV2) {
  // ARROW-17100
#ifndef ARROW_WITH_SNAPPY
  GTEST_SKIP() << "Test requires Snappy compression";
#endif
  const char* c_root = std::getenv("ARROW_TEST_DATA");
  if (!c_root) {
    GTEST_SKIP() << "ARROW_TEST_DATA not set.";
  }
  std::stringstream ss;
  ss << c_root << "/" << "parquet/ARROW-17100.parquet";
  std::string path = ss.str();
  TryReadDataFile(path);
}

TEST(TestArrowReaderAdHoc, LegacyTwoLevelList) {
  auto VerifyData = [](std::unique_ptr<ParquetFileReader> file_reader) {
    // Expected Parquet schema of legacy two-level encoding
    constexpr std::string_view kExpectedLegacyList =
        "required group field_id=-1 a (List) {\n"
        "  repeated group field_id=-1 array (List) {\n"
        "    repeated int32 field_id=-1 array;\n"
        "  }\n"
        "}\n";

    // Expected Arrow schema and data
    auto arrow_inner_list =
        field("array", list(field("array", ::arrow::int32(), /*nullable=*/false)),
              /*nullable=*/false);
    auto arrow_outer_list = list(arrow_inner_list);
    auto arrow_schema =
        ::arrow::schema({field("a", arrow_outer_list, /*nullable=*/false)});
    auto expected_table = TableFromJSON(arrow_schema, {R"([[[[1,2],[3,4]]]])"});

    // Verify Parquet schema
    auto root_group = file_reader->metadata()->schema()->group_node();
    ASSERT_EQ(1, root_group->field_count());
    std::stringstream nodeStr;
    PrintSchema(root_group->field(0).get(), nodeStr);
    ASSERT_EQ(kExpectedLegacyList, nodeStr.str());

    // Verify Arrow schema and data
    ASSERT_OK_AND_ASSIGN(auto reader,
                         FileReader::Make(default_memory_pool(), std::move(file_reader)));
    ASSERT_OK_AND_ASSIGN(auto table, reader->ReadTable());
    ASSERT_OK(table->ValidateFull());
    AssertTablesEqual(*expected_table, *table);
  };

  // Round-trip test for Parquet C++ reader and writer
  {
    // Create Parquet schema of legacy two-level encoding
    auto inner_list = GroupNode::Make("array", Repetition::REPEATED,
                                      {schema::Int32("array", Repetition::REPEATED)},
                                      LogicalType::List());
    auto outer_list =
        GroupNode::Make("a", Repetition::REQUIRED, {inner_list}, LogicalType::List());
    auto schema_node = GroupNode::Make("schema", Repetition::REQUIRED, {outer_list});

    // Create a Parquet writer to write values of nested list
    auto sink = CreateOutputStream();
    auto file_writer =
        ParquetFileWriter::Open(sink, std::dynamic_pointer_cast<GroupNode>(schema_node));
    auto row_group_writer = file_writer->AppendRowGroup();
    auto int_writer = dynamic_cast<Int32Writer*>(row_group_writer->NextColumn());
    ASSERT_TRUE(int_writer != nullptr);

    // Directly write a single row of nested list: [[1, 2],[3, 4]]
    constexpr int64_t kNumValues = 4;
    constexpr std::array<int16_t, kNumValues> kRepLevels = {0, 2, 1, 2};
    constexpr std::array<int16_t, kNumValues> kDefLevels = {2, 2, 2, 2};
    constexpr std::array<int32_t, kNumValues> kValues = {1, 2, 3, 4};
    int_writer->WriteBatch(kNumValues, kDefLevels.data(), kRepLevels.data(),
                           kValues.data());
    file_writer->Close();
    ASSERT_OK_AND_ASSIGN(auto buffer, sink->Finish());

    // Read schema and verify it applies two-level encoding of list type
    ASSERT_NO_FATAL_FAILURE(
        VerifyData(ParquetFileReader::Open(std::make_shared<BufferReader>(buffer))));
  }

  // Interoperability test for Parquet file generated by parquet-java
  {
    auto path = std::string(test::get_data_dir()) + "/old_list_structure.parquet";
    ASSERT_NO_FATAL_FAILURE(VerifyData(ParquetFileReader::OpenFile(path)));
  }
}

class TestArrowReaderAdHocSparkAndHvr
    : public ::testing::TestWithParam<
          std::tuple<std::string, std::shared_ptr<DataType>>> {};

TEST_P(TestArrowReaderAdHocSparkAndHvr, ReadDecimals) {
  std::string path(test::get_data_dir());

  std::string filename;
  std::shared_ptr<DataType> decimal_type;
  std::tie(filename, decimal_type) = GetParam();

  path += "/" + filename;
  ASSERT_GT(path.size(), 0);

  auto pool = ::arrow::default_memory_pool();

  ASSERT_OK_AND_ASSIGN(auto arrow_reader,
                       FileReader::Make(pool, ParquetFileReader::OpenFile(path, false)));
  ASSERT_OK_AND_ASSIGN(auto table, arrow_reader->ReadTable());

  std::shared_ptr<::arrow::Schema> schema;
  ASSERT_OK_NO_THROW(arrow_reader->GetSchema(&schema));
  ASSERT_EQ(1, schema->num_fields());
  ASSERT_TRUE(schema->field(0)->type()->Equals(*decimal_type));

  ASSERT_EQ(1, table->num_columns());

  constexpr int32_t expected_length = 24;

  auto value_column = table->column(0);
  ASSERT_EQ(expected_length, value_column->length());

  ASSERT_EQ(1, value_column->num_chunks());

  auto chunk = value_column->chunk(0);

  std::shared_ptr<Array> expected_array;

  ::arrow::Decimal128Builder builder(decimal_type, pool);

  for (int32_t i = 0; i < expected_length; ++i) {
    ::arrow::Decimal128 value((i + 1) * 100);
    ASSERT_OK(builder.Append(value));
  }
  ASSERT_OK(builder.Finish(&expected_array));
  AssertArraysEqual(*expected_array, *chunk);
}

INSTANTIATE_TEST_SUITE_P(
    ReadDecimals, TestArrowReaderAdHocSparkAndHvr,
    ::testing::Values(
        std::make_tuple("int32_decimal.parquet", ::arrow::decimal128(4, 2)),
        std::make_tuple("int64_decimal.parquet", ::arrow::decimal128(10, 2)),
        std::make_tuple("fixed_length_decimal.parquet", ::arrow::decimal128(25, 2)),
        std::make_tuple("fixed_length_decimal_legacy.parquet",
                        ::arrow::decimal128(13, 2)),
        std::make_tuple("byte_array_decimal.parquet", ::arrow::decimal128(4, 2))));

TEST(TestArrowReaderAdHoc, ReadFloat16Files) {
  using ::arrow::util::Float16;
  constexpr auto nan = std::numeric_limits<Float16>::quiet_NaN();

  struct TestCase {
    std::string filename;
    int32_t len;
    std::vector<Float16> vals;
  } test_cases[] = {
      {"float16_nonzeros_and_nans",
       8,
       {Float16(+1.0), Float16(-2.0), nan, Float16(+0.0), Float16(-1.0), Float16(-0.0),
        Float16(+2.0)}},
      {"float16_zeros_and_nans", 3, {Float16(+0.0), nan}},
  };

  const auto pool = ::arrow::default_memory_pool();

  for (const auto& tc : test_cases) {
    std::string path(test::get_data_dir());
    path += "/" + tc.filename + ".parquet";
    ARROW_SCOPED_TRACE("path = ", path);

    ASSERT_OK_AND_ASSIGN(
        auto reader, FileReader::Make(pool, ParquetFileReader::OpenFile(path, false)));
    ASSERT_OK_AND_ASSIGN(auto table, reader->ReadTable());

    std::shared_ptr<::arrow::Schema> schema;
    ASSERT_OK_NO_THROW(reader->GetSchema(&schema));
    ASSERT_EQ(1, schema->num_fields());
    ASSERT_EQ(schema->field(0)->type()->id(), ::arrow::Type::HALF_FLOAT);

    ASSERT_EQ(1, table->num_columns());
    auto column = table->column(0);
    ASSERT_EQ(tc.len, column->length());
    ASSERT_EQ(1, column->num_chunks());

    auto chunk = checked_pointer_cast<::arrow::HalfFloatArray>(column->chunk(0));
    ASSERT_TRUE(chunk->IsNull(0));
    for (int32_t i = 0; i < tc.len - 1; ++i) {
      const auto expected = tc.vals[i];
      const auto actual = Float16::FromBits(chunk->Value(i + 1));
      if (expected.is_nan()) {
        // NaN representations aren't guaranteed to be exact on a binary level
        ASSERT_TRUE(actual.is_nan());
      } else {
        ASSERT_EQ(expected.bits(), actual.bits());
      }
    }
  }
}

TEST(TestArrowFileReader, RecordBatchReaderEmptyRowGroups) {
  const int num_columns = 1;
  const int num_rows = 3;
  const int num_chunks = 1;

  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(MakeDoubleTable(num_columns, num_rows, num_chunks, &table));

  const int64_t row_group_size = num_rows;
  std::shared_ptr<Buffer> buffer;
  ASSERT_NO_FATAL_FAILURE(WriteTableToBuffer(table, row_group_size,
                                             default_arrow_writer_properties(), &buffer));

  auto reader = ParquetFileReader::Open(std::make_shared<BufferReader>(buffer));
  ASSERT_OK_AND_ASSIGN(auto file_reader, FileReader::Make(::arrow::default_memory_pool(),
                                                          std::move(reader)));
  // This is the important part in this test.
  std::vector<int> row_group_indices = {};
  ASSERT_OK_AND_ASSIGN(auto record_batch_reader,
                       file_reader->GetRecordBatchReader(row_group_indices));
  std::shared_ptr<::arrow::RecordBatch> record_batch;
  ASSERT_OK(record_batch_reader->ReadNext(&record_batch));
  // No read record batch for empty row groups request.
  ASSERT_FALSE(record_batch);
}

TEST(TestArrowFileReader, RecordBatchReaderEmptyInput) {
  const int num_columns = 1;
  // This is the important part in this test.
  const int num_rows = 0;
  const int num_chunks = 1;

  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(MakeDoubleTable(num_columns, num_rows, num_chunks, &table));

  const int64_t row_group_size = num_rows;
  std::shared_ptr<Buffer> buffer;
  ASSERT_NO_FATAL_FAILURE(WriteTableToBuffer(table, row_group_size,
                                             default_arrow_writer_properties(), &buffer));

  auto reader = ParquetFileReader::Open(std::make_shared<BufferReader>(buffer));
  ASSERT_OK_AND_ASSIGN(auto file_reader, FileReader::Make(::arrow::default_memory_pool(),
                                                          std::move(reader)));
  ASSERT_OK_AND_ASSIGN(auto record_batch_reader, file_reader->GetRecordBatchReader());
  std::shared_ptr<::arrow::RecordBatch> record_batch;
  ASSERT_OK(record_batch_reader->ReadNext(&record_batch));
  // No read record batch for empty data.
  ASSERT_FALSE(record_batch);
}

TEST(TestArrowColumnReader, NextBatchZeroBatchSize) {
  const int num_columns = 1;
  const int num_rows = 3;
  const int num_chunks = 1;

  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(MakeDoubleTable(num_columns, num_rows, num_chunks, &table));

  const int64_t row_group_size = num_rows;
  std::shared_ptr<Buffer> buffer;
  ASSERT_NO_FATAL_FAILURE(WriteTableToBuffer(table, row_group_size,
                                             default_arrow_writer_properties(), &buffer));

  auto reader = ParquetFileReader::Open(std::make_shared<BufferReader>(buffer));
  ASSERT_OK_AND_ASSIGN(auto file_reader, FileReader::Make(::arrow::default_memory_pool(),
                                                          std::move(reader)));
  std::unique_ptr<arrow::ColumnReader> column_reader;
  ASSERT_OK(file_reader->GetColumn(0, &column_reader));
  std::shared_ptr<ChunkedArray> chunked_array;
  // This is the important part in this test.
  ASSERT_OK(column_reader->NextBatch(0, &chunked_array));
  ASSERT_EQ(0, chunked_array->length());
}

TEST(TestArrowColumnReader, NextBatchEmptyInput) {
  const int num_columns = 1;
  // This is the important part in this test.
  const int num_rows = 0;
  const int num_chunks = 1;

  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(MakeDoubleTable(num_columns, num_rows, num_chunks, &table));

  const int64_t row_group_size = num_rows;
  std::shared_ptr<Buffer> buffer;
  ASSERT_NO_FATAL_FAILURE(WriteTableToBuffer(table, row_group_size,
                                             default_arrow_writer_properties(), &buffer));

  auto reader = ParquetFileReader::Open(std::make_shared<BufferReader>(buffer));
  ASSERT_OK_AND_ASSIGN(auto file_reader, FileReader::Make(::arrow::default_memory_pool(),
                                                          std::move(reader)));
  std::unique_ptr<arrow::ColumnReader> column_reader;
  ASSERT_OK(file_reader->GetColumn(0, &column_reader));
  std::shared_ptr<ChunkedArray> chunked_array;
  ASSERT_OK(column_reader->NextBatch(10, &chunked_array));
  ASSERT_EQ(0, chunked_array->length());
}

// direct-as-possible translation of
// pyarrow/tests/test_parquet.py::test_validate_schema_write_table
TEST(TestArrowWriterAdHoc, SchemaMismatch) {
  auto pool = ::arrow::default_memory_pool();
  auto writer_schm = ::arrow::schema({field("POS", ::arrow::uint32())});
  auto table_schm = ::arrow::schema({field("POS", ::arrow::int64())});
  using ::arrow::io::BufferOutputStream;
  ASSERT_OK_AND_ASSIGN(auto outs, BufferOutputStream::Create(1 << 10, pool));
  auto props = default_writer_properties();
  std::unique_ptr<arrow::FileWriter> writer;
  ASSERT_OK_AND_ASSIGN(writer, arrow::FileWriter::Open(*writer_schm, pool, outs, props));
  std::shared_ptr<::arrow::Array> col;
  ::arrow::Int64Builder builder;
  ASSERT_OK(builder.Append(1));
  ASSERT_OK(builder.Finish(&col));
  auto tbl = ::arrow::Table::Make(table_schm, {col});
  ASSERT_RAISES(Invalid, writer->WriteTable(*tbl, 1));
}

class TestArrowWriteDictionary : public ::testing::TestWithParam<ParquetDataPageVersion> {
 public:
  ParquetDataPageVersion GetParquetDataPageVersion() { return GetParam(); }
};

TEST_P(TestArrowWriteDictionary, Statistics) {
  std::vector<std::shared_ptr<::arrow::Array>> test_dictionaries = {
      ArrayFromJSON(::arrow::utf8(), R"(["b", "c", "d", "a", "b", "c", "d", "a"])"),
      ArrayFromJSON(::arrow::utf8(), R"(["b", "c", "d", "a", "b", "c", "d", "a"])"),
      ArrayFromJSON(::arrow::binary(), R"(["d", "c", "b", "a", "d", "c", "b", "a"])"),
      ArrayFromJSON(::arrow::large_utf8(), R"(["a", "b", "c", "a", "b", "c"])")};
  std::vector<std::shared_ptr<::arrow::Array>> test_indices = {
      ArrayFromJSON(::arrow::int32(), R"([0, null, 3, 0, null, 3])"),
      ArrayFromJSON(::arrow::int32(), R"([0, 1, null, 0, 1, null])"),
      ArrayFromJSON(::arrow::int32(), R"([0, 1, 3, 0, 1, 3])"),
      ArrayFromJSON(::arrow::int32(), R"([null, null, null, null, null, null])")};
  // Arrays will be written with 3 values per row group, 2 values per data page.  The
  // row groups are identical for ease of testing.
  std::vector<int32_t> expected_valid_counts = {2, 2, 3, 0};
  std::vector<int32_t> expected_null_counts = {1, 1, 0, 3};
  std::vector<int> expected_num_data_pages = {2, 2, 2, 1};
  std::vector<std::vector<int32_t>> expected_valid_by_page = {
      {1, 1}, {2, 0}, {2, 1}, {0}};
  std::vector<std::vector<int64_t>> expected_null_by_page = {{1, 0}, {0, 1}, {0, 0}, {3}};
  std::vector<int32_t> expected_dict_counts = {4, 4, 4, 3};
  // Pairs of (min, max)
  std::vector<std::vector<std::string>> expected_min_max_ = {
      {"a", "b"}, {"b", "c"}, {"a", "d"}, {"", ""}};

  const std::vector<std::vector<std::vector<std::string>>> expected_min_by_page = {
      {{"b", "a"}, {"b", "a"}}, {{"b", "b"}, {"b", "b"}}, {{"c", "a"}, {"c", "a"}}};
  const std::vector<std::vector<std::vector<std::string>>> expected_max_by_page = {
      {{"b", "a"}, {"b", "a"}}, {{"c", "c"}, {"c", "c"}}, {{"d", "a"}, {"d", "a"}}};
  const std::vector<std::vector<std::vector<bool>>> expected_has_min_max_by_page = {
      {{true, true}, {true, true}},
      {{true, false}, {true, false}},
      {{true, true}, {true, true}},
      {{false}, {false}}};

  for (std::size_t case_index = 0; case_index < test_dictionaries.size(); case_index++) {
    SCOPED_TRACE(test_dictionaries[case_index]->type()->ToString());
    ASSERT_OK_AND_ASSIGN(std::shared_ptr<::arrow::Array> dict_encoded,
                         ::arrow::DictionaryArray::FromArrays(
                             test_indices[case_index], test_dictionaries[case_index]));
    std::shared_ptr<::arrow::Schema> schema =
        ::arrow::schema({::arrow::field("values", dict_encoded->type())});
    std::shared_ptr<::arrow::Table> table = ::arrow::Table::Make(schema, {dict_encoded});

    std::shared_ptr<::arrow::ResizableBuffer> serialized_data = AllocateBuffer();
    auto out_stream = std::make_shared<::arrow::io::BufferOutputStream>(serialized_data);
    std::shared_ptr<WriterProperties> writer_properties =
        WriterProperties::Builder()
            .max_row_group_length(3)
            ->data_page_version(this->GetParquetDataPageVersion())
            ->write_batch_size(2)
            ->data_pagesize(2)
            ->disable_write_page_index()
            ->build();
    std::unique_ptr<FileWriter> writer;
    ASSERT_OK_AND_ASSIGN(
        writer, FileWriter::Open(*schema, ::arrow::default_memory_pool(), out_stream,
                                 writer_properties, default_arrow_writer_properties()));
    ASSERT_OK(writer->WriteTable(*table, std::numeric_limits<int64_t>::max()));
    ASSERT_OK(writer->Close());
    ASSERT_OK(out_stream->Close());

    auto buffer_reader = std::make_shared<::arrow::io::BufferReader>(serialized_data);
    std::unique_ptr<ParquetFileReader> parquet_reader =
        ParquetFileReader::Open(std::move(buffer_reader));

    // Check row group statistics
    std::shared_ptr<FileMetaData> metadata = parquet_reader->metadata();
    ASSERT_EQ(metadata->num_row_groups(), 2);
    for (int row_group_index = 0; row_group_index < 2; row_group_index++) {
      ASSERT_EQ(metadata->RowGroup(row_group_index)->num_columns(), 1);
      std::shared_ptr<Statistics> stats =
          metadata->RowGroup(row_group_index)->ColumnChunk(0)->statistics();

      EXPECT_EQ(stats->num_values(), expected_valid_counts[case_index]);
      EXPECT_EQ(stats->null_count(), expected_null_counts[case_index]);

      std::vector<std::string> case_expected_min_max = expected_min_max_[case_index];
      EXPECT_EQ(stats->EncodeMin(), case_expected_min_max[0]);
      EXPECT_EQ(stats->EncodeMax(), case_expected_min_max[1]);
    }

    for (int row_group_index = 0; row_group_index < 2; row_group_index++) {
      std::unique_ptr<PageReader> page_reader =
          parquet_reader->RowGroup(row_group_index)->GetColumnPageReader(0);
      std::shared_ptr<Page> page = page_reader->NextPage();
      ASSERT_NE(page, nullptr);
      DictionaryPage* dict_page = (DictionaryPage*)page.get();
      ASSERT_EQ(dict_page->num_values(), expected_dict_counts[case_index]);
      for (int page_index = 0; page_index < expected_num_data_pages[case_index];
           page_index++) {
        page = page_reader->NextPage();
        ASSERT_NE(page, nullptr);
        DataPage* data_page = (DataPage*)page.get();
        const EncodedStatistics& stats = data_page->statistics();
        EXPECT_EQ(stats.null_count, expected_null_by_page[case_index][page_index]);

        auto expect_has_min_max =
            expected_has_min_max_by_page[case_index][row_group_index][page_index];
        EXPECT_EQ(stats.has_min, expect_has_min_max);
        EXPECT_EQ(stats.has_max, expect_has_min_max);
        if (expect_has_min_max) {
          EXPECT_EQ(stats.min(),
                    expected_min_by_page[case_index][row_group_index][page_index]);
          EXPECT_EQ(stats.max(),
                    expected_max_by_page[case_index][row_group_index][page_index]);
        }

        EXPECT_EQ(data_page->num_values(),
                  expected_valid_by_page[case_index][page_index] +
                      expected_null_by_page[case_index][page_index]);
      }
      ASSERT_EQ(page_reader->NextPage(), nullptr);
    }
  }
}

INSTANTIATE_TEST_SUITE_P(WriteDictionary, TestArrowWriteDictionary,
                         ::testing::Values(ParquetDataPageVersion::V1,
                                           ParquetDataPageVersion::V2));

TEST_P(TestArrowWriteDictionary, StatisticsUnifiedDictionary) {
  // Two chunks, with a shared dictionary
  std::shared_ptr<::arrow::Table> table;
  std::shared_ptr<::arrow::DataType> dict_type =
      ::arrow::dictionary(::arrow::int32(), ::arrow::utf8());
  std::shared_ptr<::arrow::Schema> schema =
      ::arrow::schema({::arrow::field("values", dict_type)});
  {
    // It's important there are no duplicate values in the dictionary, otherwise
    // we trigger the WriteDense() code path which side-steps dictionary encoding.
    std::shared_ptr<::arrow::Array> test_dictionary =
        ArrayFromJSON(::arrow::utf8(), R"(["b", "c", "d", "a"])");
    std::vector<std::shared_ptr<::arrow::Array>> test_indices = {
        ArrayFromJSON(::arrow::int32(),
                      R"([3, null, 3, 3, null, 3])"),  // ["a", null "a", "a", null, "a"]
        ArrayFromJSON(
            ::arrow::int32(),
            R"([0, 3, null, 0, null, 1])")};  // ["b", "a", null, "b", null, "c"]

    ::arrow::ArrayVector chunks = {
        std::make_shared<DictionaryArray>(dict_type, test_indices[0], test_dictionary),
        std::make_shared<DictionaryArray>(dict_type, test_indices[1], test_dictionary),
    };
    std::shared_ptr<ChunkedArray> arr = std::make_shared<ChunkedArray>(chunks, dict_type);
    table = ::arrow::Table::Make(schema, {arr});
  }

  std::shared_ptr<::arrow::ResizableBuffer> serialized_data = AllocateBuffer();
  auto out_stream = std::make_shared<::arrow::io::BufferOutputStream>(serialized_data);
  {
    // Will write data as two row groups, one with 9 rows and one with 3.
    std::shared_ptr<WriterProperties> writer_properties =
        WriterProperties::Builder()
            .max_row_group_length(9)
            ->data_page_version(this->GetParquetDataPageVersion())
            ->write_batch_size(3)
            ->data_pagesize(3)
            ->disable_write_page_index()
            ->build();
    std::unique_ptr<FileWriter> writer;
    ASSERT_OK_AND_ASSIGN(
        writer, FileWriter::Open(*schema, ::arrow::default_memory_pool(), out_stream,
                                 writer_properties, default_arrow_writer_properties()));
    ASSERT_OK(writer->WriteTable(*table, std::numeric_limits<int64_t>::max()));
    ASSERT_OK(writer->Close());
    ASSERT_OK(out_stream->Close());
  }

  auto buffer_reader = std::make_shared<::arrow::io::BufferReader>(serialized_data);
  std::unique_ptr<ParquetFileReader> parquet_reader =
      ParquetFileReader::Open(std::move(buffer_reader));
  // Check row group statistics
  std::shared_ptr<FileMetaData> metadata = parquet_reader->metadata();
  ASSERT_EQ(metadata->num_row_groups(), 2);
  ASSERT_EQ(metadata->RowGroup(0)->num_rows(), 9);
  ASSERT_EQ(metadata->RowGroup(1)->num_rows(), 3);
  auto stats0 = metadata->RowGroup(0)->ColumnChunk(0)->statistics();
  auto stats1 = metadata->RowGroup(1)->ColumnChunk(0)->statistics();
  ASSERT_EQ(stats0->num_values(), 6);
  ASSERT_EQ(stats1->num_values(), 2);
  ASSERT_EQ(stats0->null_count(), 3);
  ASSERT_EQ(stats1->null_count(), 1);
  ASSERT_EQ(stats0->EncodeMin(), "a");
  ASSERT_EQ(stats1->EncodeMin(), "b");
  ASSERT_EQ(stats0->EncodeMax(), "b");
  ASSERT_EQ(stats1->EncodeMax(), "c");

  // Check page statistics
  const auto expected_page_type =
      GetParquetDataPageVersion() == ParquetDataPageVersion::V1 ? PageType::DATA_PAGE
                                                                : PageType::DATA_PAGE_V2;
  auto rg0_page_reader = parquet_reader->RowGroup(0)->GetColumnPageReader(0);
  ASSERT_EQ(PageType::DICTIONARY_PAGE, rg0_page_reader->NextPage()->type());
  const std::vector<std::string> rg0_min_values = {"a", "a", "a"};
  const std::vector<std::string> rg0_max_values = {"a", "a", "b"};
  for (int i = 0; i < 3; ++i) {
    auto page = rg0_page_reader->NextPage();
    ASSERT_EQ(expected_page_type, page->type());
    auto data_page = std::static_pointer_cast<DataPage>(page);
    ASSERT_EQ(3, data_page->num_values());
    const auto& stats = data_page->statistics();
    EXPECT_EQ(1, stats.null_count);
    EXPECT_EQ(rg0_min_values[i], stats.min());
    EXPECT_EQ(rg0_max_values[i], stats.max());
  }
  ASSERT_EQ(rg0_page_reader->NextPage(), nullptr);

  auto rg1_page_reader = parquet_reader->RowGroup(1)->GetColumnPageReader(0);
  ASSERT_EQ(PageType::DICTIONARY_PAGE, rg1_page_reader->NextPage()->type());
  {
    auto page = rg1_page_reader->NextPage();
    ASSERT_EQ(expected_page_type, page->type());
    auto data_page = std::static_pointer_cast<DataPage>(page);
    ASSERT_EQ(3, data_page->num_values());
    const auto& stats = data_page->statistics();
    EXPECT_EQ(1, stats.null_count);
    EXPECT_EQ("b", stats.min());
    EXPECT_EQ("c", stats.max());
  }
  ASSERT_EQ(rg1_page_reader->NextPage(), nullptr);
}

TEST_P(TestArrowWriteDictionary, StatisticsWithNullsMatchingDictLength) {
  // Check that dict-encoded inputs produce correct statistics (GH-55272)
  auto dict_type = ::arrow::dictionary(::arrow::int32(), ::arrow::utf8());
  auto schema = ::arrow::schema({::arrow::field("values", dict_type)});

  struct DictionaryCase {
    std::string dictionary_json;
    std::string indices_json;
    int expected_null_count;
    std::string expected_min;
    std::string expected_max;
  };
  const auto dict_cases = std::vector<DictionaryCase>{
      {R"(["a", "b"])", R"([0, 0])", 0, "a", "a"},
      {R"(["a", "b"])", R"([0, null, 0])", 1, "a", "a"},
      {R"(["a", "b"])", R"([1, 0])", 0, "a", "b"},
      {R"(["a", "b"])", R"([1, null, 0])", 1, "a", "b"},
  };

  for (const auto& dict_case : dict_cases) {
    auto dictionary = ArrayFromJSON(::arrow::utf8(), dict_case.dictionary_json);
    auto indices = ArrayFromJSON(::arrow::int32(), dict_case.indices_json);
    ASSERT_OK_AND_ASSIGN(auto dict_array, ::arrow::DictionaryArray::FromArrays(
                                              dict_type, indices, dictionary));
    auto table = ::arrow::Table::Make(schema, {dict_array});

    std::shared_ptr<::arrow::ResizableBuffer> serialized_data = AllocateBuffer();
    auto out_stream = std::make_shared<::arrow::io::BufferOutputStream>(serialized_data);

    std::shared_ptr<WriterProperties> writer_properties =
        WriterProperties::Builder()
            .data_page_version(this->GetParquetDataPageVersion())
            ->build();
    std::unique_ptr<FileWriter> writer;
    ASSERT_OK_AND_ASSIGN(
        writer, FileWriter::Open(*schema, ::arrow::default_memory_pool(), out_stream,
                                 writer_properties, default_arrow_writer_properties()));
    ASSERT_OK(writer->WriteTable(*table, std::numeric_limits<int64_t>::max()));
    ASSERT_OK(writer->Close());
    ASSERT_OK(out_stream->Close());

    auto buffer_reader = std::make_shared<::arrow::io::BufferReader>(serialized_data);
    std::unique_ptr<ParquetFileReader> parquet_reader =
        ParquetFileReader::Open(std::move(buffer_reader));

    std::shared_ptr<FileMetaData> metadata = parquet_reader->metadata();
    ASSERT_EQ(metadata->num_row_groups(), 1);
    auto stats = metadata->RowGroup(0)->ColumnChunk(0)->statistics();
    ASSERT_NE(stats, nullptr);
    EXPECT_EQ(stats->num_values(), 2);
    EXPECT_EQ(stats->null_count(), dict_case.expected_null_count);
    EXPECT_EQ(stats->EncodeMin(), dict_case.expected_min);
    EXPECT_EQ(stats->EncodeMax(), dict_case.expected_max);
  }
}

TEST_P(TestArrowWriteDictionary, NestedDictionaryParentNullStatistics) {
  // Ensure statistics accurately reflect parent nulls for nested dictionary columns.
  auto dict_type = ::arrow::dictionary(::arrow::int32(), ::arrow::utf8());
  auto inner_field = ::arrow::field("inner", dict_type, /*nullable=*/false);
  auto struct_type = ::arrow::struct_({inner_field});
  auto schema = ::arrow::schema({::arrow::field("root", struct_type, /*nullable=*/true)});

  auto dictionary = ArrayFromJSON(::arrow::utf8(), R"(["a", "b"])");
  auto indices = ArrayFromJSON(::arrow::int32(), R"([0, 0, 1])");
  ASSERT_OK_AND_ASSIGN(auto inner_dict, ::arrow::DictionaryArray::FromArrays(
                                            dict_type, indices, dictionary));

  // Parent struct validity bitmap: [valid, null, valid]
  ::arrow::TypedBufferBuilder<bool> bitmap_builder;
  ASSERT_OK(bitmap_builder.Append(true));
  ASSERT_OK(bitmap_builder.Append(false));
  ASSERT_OK(bitmap_builder.Append(true));
  ASSERT_OK_AND_ASSIGN(auto null_bitmap, bitmap_builder.Finish());

  ASSERT_OK_AND_ASSIGN(auto struct_array, ::arrow::StructArray::Make(
                                              {inner_dict}, {inner_field}, null_bitmap));
  auto table = ::arrow::Table::Make(schema, {struct_array});

  std::shared_ptr<::arrow::ResizableBuffer> serialized_data = AllocateBuffer();
  auto out_stream = std::make_shared<::arrow::io::BufferOutputStream>(serialized_data);

  std::shared_ptr<WriterProperties> writer_properties =
      WriterProperties::Builder()
          .data_page_version(this->GetParquetDataPageVersion())
          ->build();
  std::unique_ptr<FileWriter> writer;
  ASSERT_OK_AND_ASSIGN(
      writer, FileWriter::Open(*schema, ::arrow::default_memory_pool(), out_stream,
                               writer_properties, default_arrow_writer_properties()));
  ASSERT_OK(writer->WriteTable(*table, std::numeric_limits<int64_t>::max()));
  ASSERT_OK(writer->Close());
  ASSERT_OK(out_stream->Close());

  auto buffer_reader = std::make_shared<::arrow::io::BufferReader>(serialized_data);
  std::unique_ptr<ParquetFileReader> parquet_reader =
      ParquetFileReader::Open(std::move(buffer_reader));

  std::shared_ptr<FileMetaData> metadata = parquet_reader->metadata();
  ASSERT_EQ(metadata->num_row_groups(), 1);
  auto stats = metadata->RowGroup(0)->ColumnChunk(0)->statistics();
  ASSERT_NE(stats, nullptr);
  // There are 2 valid inner values and 1 null (from the parent struct)
  EXPECT_EQ(stats->num_values(), 2);
  EXPECT_EQ(stats->null_count(), 1);
  EXPECT_EQ(stats->EncodeMin(), "a");
  EXPECT_EQ(stats->EncodeMax(), "b");

  // In V2, verify that the data page header num_nulls matches page statistics
  if (this->GetParquetDataPageVersion() == ParquetDataPageVersion::V2) {
    auto rg_reader = parquet_reader->RowGroup(0)->GetColumnPageReader(0);
    auto dict_page = rg_reader->NextPage();
    ASSERT_NE(dict_page, nullptr);
    ASSERT_EQ(dict_page->type(), PageType::DICTIONARY_PAGE);
    auto page = rg_reader->NextPage();
    ASSERT_NE(page, nullptr);
    ASSERT_EQ(page->type(), PageType::DATA_PAGE_V2);
    auto data_page_v2 = std::static_pointer_cast<DataPageV2>(page);
    EXPECT_EQ(data_page_v2->num_nulls(), 1);
    EXPECT_EQ(data_page_v2->num_rows(), 3);
    EXPECT_EQ(data_page_v2->num_values(), 3);
  }
}

// ----------------------------------------------------------------------
// Tests for directly reading DictionaryArray

class TestArrowReadDictionary : public ::testing::TestWithParam<double> {
 public:
  static constexpr int kNumRowGroups = 16;

  struct {
    int num_rows = 1024 * kNumRowGroups;
    int num_row_groups = kNumRowGroups;
    int num_uniques = 128;
  } options;

  void SetUp() override {
    properties_ = default_arrow_reader_properties();

    GenerateData(GetParam());
  }

  void GenerateData(double null_probability) {
    constexpr int64_t min_length = 2;
    constexpr int64_t max_length = 100;
    ::arrow::random::RandomArrayGenerator rag(0);
    dense_values_ = rag.StringWithRepeats(options.num_rows, options.num_uniques,
                                          min_length, max_length, null_probability);
    expected_dense_ = MakeSimpleTable(dense_values_, /*nullable=*/true);
  }

  void TearDown() override {}

  void WriteSimple() {
    // Write `num_row_groups` row groups; each row group will have a different dictionary
    ASSERT_NO_FATAL_FAILURE(
        WriteTableToBuffer(expected_dense_, options.num_rows / options.num_row_groups,
                           default_arrow_writer_properties(), &buffer_));
  }

  void CheckReadWholeFile(const Table& expected) {
    ASSERT_OK_AND_ASSIGN(auto reader, GetReader());

    ASSERT_OK_AND_ASSIGN(auto actual, reader->ReadTable());
    ::arrow::AssertTablesEqual(expected, *actual, /*same_chunk_layout=*/false);
  }

  void CheckStreamReadWholeFile(const Table& expected) {
    ASSERT_OK_AND_ASSIGN(auto reader, GetReader());

    ASSERT_OK_AND_ASSIGN(auto rb, reader->GetRecordBatchReader(
                                      ::arrow::internal::Iota(options.num_row_groups)));

    ASSERT_OK_AND_ASSIGN(auto actual, rb->ToTable());
    ::arrow::AssertTablesEqual(expected, *actual, /*same_chunk_layout=*/false);
  }

  static std::vector<double> null_probabilities() { return {0.0, 0.5, 1}; }

 protected:
  std::shared_ptr<Array> dense_values_;
  std::shared_ptr<Table> expected_dense_;
  std::shared_ptr<Table> expected_dict_;
  std::shared_ptr<Buffer> buffer_;
  ArrowReaderProperties properties_;

  ::arrow::Result<std::unique_ptr<FileReader>> GetReader() {
    std::unique_ptr<FileReader> reader;

    FileReaderBuilder builder;
    RETURN_NOT_OK(builder.Open(std::make_shared<BufferReader>(buffer_)));
    RETURN_NOT_OK(builder.properties(properties_)->Build(&reader));

    return reader;
  }
};

void AsDictionary32Encoded(const Array& arr, std::shared_ptr<Array>* out) {
  ::arrow::StringDictionary32Builder builder(default_memory_pool());
  const auto& string_array = static_cast<const ::arrow::StringArray&>(arr);
  ASSERT_OK(builder.AppendArray(string_array));
  ASSERT_OK(builder.Finish(out));
}

TEST_P(TestArrowReadDictionary, ReadWholeFileDict) {
  properties_.set_read_dictionary(0, true);

  WriteSimple();

  auto num_row_groups = options.num_row_groups;
  auto chunk_size = options.num_rows / num_row_groups;

  std::vector<std::shared_ptr<Array>> chunks(num_row_groups);
  for (int i = 0; i < num_row_groups; ++i) {
    AsDictionary32Encoded(*dense_values_->Slice(chunk_size * i, chunk_size), &chunks[i]);
  }
  auto ex_table = MakeSimpleTable(std::make_shared<ChunkedArray>(chunks),
                                  /*nullable=*/true);
  CheckReadWholeFile(*ex_table);
}

TEST_P(TestArrowReadDictionary, ZeroChunksListOfDictionary) {
  // ARROW-8799
  properties_.set_read_dictionary(0, true);
  dense_values_.reset();
  auto values = std::make_shared<ChunkedArray>(::arrow::ArrayVector{},
                                               ::arrow::list(::arrow::utf8()));
  options.num_rows = 0;
  options.num_uniques = 0;
  options.num_row_groups = 1;
  expected_dense_ = MakeSimpleTable(values, false);

  WriteSimple();

  ASSERT_OK_AND_ASSIGN(auto reader, GetReader());

  std::unique_ptr<ColumnReader> column_reader;
  ASSERT_OK_NO_THROW(reader->GetColumn(0, &column_reader));

  std::shared_ptr<ChunkedArray> chunked_out;
  ASSERT_OK(column_reader->NextBatch(1 << 15, &chunked_out));

  ASSERT_EQ(chunked_out->length(), 0);
  ASSERT_EQ(chunked_out->num_chunks(), 1);
}

TEST_P(TestArrowReadDictionary, IncrementalReads) {
  // ARROW-6895
  options.num_rows = 100;
  options.num_uniques = 10;
  SetUp();

  properties_.set_read_dictionary(0, true);

  // Just write a single row group
  ASSERT_NO_FATAL_FAILURE(WriteTableToBuffer(
      expected_dense_, options.num_rows, default_arrow_writer_properties(), &buffer_));

  // Read in one shot
  ASSERT_OK_AND_ASSIGN(std::unique_ptr<FileReader> reader, GetReader());
  ASSERT_OK_AND_ASSIGN(auto expected, reader->ReadTable());

  ASSERT_OK_AND_ASSIGN(reader, GetReader());
  std::unique_ptr<ColumnReader> col;
  ASSERT_OK(reader->GetColumn(0, &col));

  int num_reads = 4;
  int batch_size = options.num_rows / num_reads;

  for (int i = 0; i < num_reads; ++i) {
    std::shared_ptr<ChunkedArray> chunk;
    ASSERT_OK(col->NextBatch(batch_size, &chunk));

    ASSERT_OK_AND_ASSIGN(std::shared_ptr<Array> result_dense,
                         ::arrow::compute::Cast(*chunk->chunk(0), ::arrow::utf8()));
    AssertArraysEqual(*dense_values_->Slice(i * batch_size, batch_size), *result_dense);
  }
}

TEST_P(TestArrowReadDictionary, StreamReadWholeFileDict) {
  // ARROW-6895 and ARROW-7545 reading a parquet file with a dictionary of
  // binary data, e.g. String, will return invalid values when using the
  // RecordBatchReader (stream) interface. In some cases, this will trigger an
  // infinite loop of the calling thread.

  // Recompute generated data with only one row-group
  options.num_row_groups = 1;
  options.num_rows = 16;
  options.num_uniques = 7;
  SetUp();
  WriteSimple();

  // Would trigger an infinite loop when requesting a batch greater than the
  // number of available rows in a row group.
  properties_.set_batch_size(options.num_rows * 2);
  CheckStreamReadWholeFile(*expected_dense_);
}

TEST_P(TestArrowReadDictionary, ReadWholeFileDense) {
  properties_.set_read_dictionary(0, false);
  WriteSimple();
  CheckReadWholeFile(*expected_dense_);
}

INSTANTIATE_TEST_SUITE_P(
    ReadDictionary, TestArrowReadDictionary,
    ::testing::ValuesIn(TestArrowReadDictionary::null_probabilities()));

TEST(TestArrowWriteDictionaries, ChangingDictionaries) {
  constexpr int num_unique = 50;
  constexpr int repeat = 10000;
  constexpr int64_t min_length = 2;
  constexpr int64_t max_length = 20;
  ::arrow::random::RandomArrayGenerator rag(0);
  auto values = rag.StringWithRepeats(repeat * num_unique, num_unique, min_length,
                                      max_length, /*null_probability=*/0.1);
  auto expected = MakeSimpleTable(values, /*nullable=*/true);

  const int num_chunks = 10;
  std::vector<std::shared_ptr<Array>> chunks(num_chunks);
  const int64_t chunk_size = values->length() / num_chunks;
  for (int i = 0; i < num_chunks; ++i) {
    AsDictionary32Encoded(*values->Slice(chunk_size * i, chunk_size), &chunks[i]);
  }

  auto dict_table = MakeSimpleTable(std::make_shared<ChunkedArray>(chunks),
                                    /*nullable=*/true);

  std::shared_ptr<Table> actual;
  DoRoundtrip(dict_table, /*row_group_size=*/values->length() / 2, &actual);
  ::arrow::AssertTablesEqual(*expected, *actual, /*same_chunk_layout=*/false);
}

TEST(TestArrowWriteDictionaries, AutoReadAsDictionary) {
  constexpr int num_unique = 50;
  constexpr int repeat = 100;
  constexpr int64_t min_length = 2;
  constexpr int64_t max_length = 20;
  ::arrow::random::RandomArrayGenerator rag(0);
  auto values = rag.StringWithRepeats(repeat * num_unique, num_unique, min_length,
                                      max_length, /*null_probability=*/0.1);
  std::shared_ptr<Array> dict_values;
  AsDictionary32Encoded(*values, &dict_values);

  auto expected = MakeSimpleTable(dict_values, /*nullable=*/true);
  auto expected_dense = MakeSimpleTable(values, /*nullable=*/true);

  auto props_store_schema = ArrowWriterProperties::Builder().store_schema()->build();
  std::shared_ptr<Table> actual, actual_dense;

  DoRoundtrip(expected, values->length(), &actual, default_writer_properties(),
              props_store_schema);
  ::arrow::AssertTablesEqual(*expected, *actual);

  auto props_no_store_schema = ArrowWriterProperties::Builder().build();
  DoRoundtrip(expected, values->length(), &actual_dense, default_writer_properties(),
              props_no_store_schema);
  ::arrow::AssertTablesEqual(*expected_dense, *actual_dense);
}

TEST(TestArrowWriteDictionaries, NestedSubfield) {
  auto offsets = ::arrow::ArrayFromJSON(::arrow::int32(), "[0, 0, 2, 3]");
  auto indices = ::arrow::ArrayFromJSON(::arrow::int32(), "[0, 0, 0]");
  auto dict = ::arrow::ArrayFromJSON(::arrow::utf8(), "[\"foo\"]");

  auto dict_ty = ::arrow::dictionary(::arrow::int32(), ::arrow::utf8());
  ASSERT_OK_AND_ASSIGN(auto dict_values,
                       ::arrow::DictionaryArray::FromArrays(dict_ty, indices, dict));
  ASSERT_OK_AND_ASSIGN(auto values,
                       ::arrow::ListArray::FromArrays(*offsets, *dict_values));

  auto table = MakeSimpleTable(values, /*nullable=*/true);

  auto props_store_schema = ArrowWriterProperties::Builder().store_schema()->build();
  std::shared_ptr<Table> actual;
  DoRoundtrip(table, values->length(), &actual, default_writer_properties(),
              props_store_schema);

  ::arrow::AssertTablesEqual(*table, *actual);
}

#ifdef ARROW_CSV

class TestArrowReadDeltaEncoding : public ::testing::Test {
 public:
  void ReadTableFromParquetFile(const std::string& file_name,
                                std::shared_ptr<Table>* out) {
    auto file = test::get_data_file(file_name);
    auto pool = ::arrow::default_memory_pool();
    ASSERT_OK_AND_ASSIGN(
        auto parquet_reader,
        FileReader::Make(pool, ParquetFileReader::OpenFile(file, false)));
    ASSERT_OK_AND_ASSIGN(*out, parquet_reader->ReadTable());
    ASSERT_OK((*out)->ValidateFull());
  }

  void ReadTableFromCSVFile(const std::string& file_name,
                            const ::arrow::csv::ConvertOptions& convert_options,
                            std::shared_ptr<Table>* out) {
    auto file = test::get_data_file(file_name);
    ASSERT_OK_AND_ASSIGN(auto input_file, ::arrow::io::ReadableFile::Open(file));
    ASSERT_OK_AND_ASSIGN(auto csv_reader,
                         ::arrow::csv::TableReader::Make(
                             ::arrow::io::default_io_context(), input_file,
                             ::arrow::csv::ReadOptions::Defaults(),
                             ::arrow::csv::ParseOptions::Defaults(), convert_options));
    ASSERT_OK_AND_ASSIGN(*out, csv_reader->Read());
  }
};

TEST_F(TestArrowReadDeltaEncoding, DeltaBinaryPacked) {
  std::shared_ptr<::arrow::Table> actual_table, expect_table;
  ReadTableFromParquetFile("delta_binary_packed.parquet", &actual_table);

  auto convert_options = ::arrow::csv::ConvertOptions::Defaults();
  for (int i = 0; i <= 64; ++i) {
    std::string column_name = "bitwidth" + std::to_string(i);
    convert_options.column_types[column_name] = ::arrow::int64();
  }
  convert_options.column_types["int_value"] = ::arrow::int32();
  ReadTableFromCSVFile("delta_binary_packed_expect.csv", convert_options, &expect_table);

  ::arrow::AssertTablesEqual(*actual_table, *expect_table);
}

TEST_F(TestArrowReadDeltaEncoding, DeltaByteArray) {
  std::shared_ptr<::arrow::Table> actual_table, expect_table;
  ReadTableFromParquetFile("delta_byte_array.parquet", &actual_table);

  auto convert_options = ::arrow::csv::ConvertOptions::Defaults();
  std::vector<std::string> column_names = {
      "c_customer_id", "c_salutation",          "c_first_name",
      "c_last_name",   "c_preferred_cust_flag", "c_birth_country",
      "c_login",       "c_email_address",       "c_last_review_date"};
  for (auto name : column_names) {
    convert_options.column_types[name] = ::arrow::utf8();
  }
  convert_options.strings_can_be_null = true;
  ReadTableFromCSVFile("delta_byte_array_expect.csv", convert_options, &expect_table);

  ::arrow::AssertTablesEqual(*actual_table, *expect_table, false);
}

TEST_F(TestArrowReadDeltaEncoding, IncrementalDecodeDeltaByteArray) {
  auto file = test::get_data_file("delta_byte_array.parquet");
  auto pool = ::arrow::default_memory_pool();
  const int64_t batch_size = 100;
  ArrowReaderProperties properties = default_arrow_reader_properties();
  properties.set_batch_size(batch_size);
  ASSERT_OK_AND_ASSIGN(
      auto parquet_reader,
      FileReader::Make(pool, ParquetFileReader::OpenFile(file, false), properties));
  ASSERT_OK_AND_ASSIGN(auto rb_reader, parquet_reader->GetRecordBatchReader());

  auto convert_options = ::arrow::csv::ConvertOptions::Defaults();
  std::vector<std::string> column_names = {
      "c_customer_id", "c_salutation",          "c_first_name",
      "c_last_name",   "c_preferred_cust_flag", "c_birth_country",
      "c_login",       "c_email_address",       "c_last_review_date"};
  for (auto name : column_names) {
    convert_options.column_types[name] = ::arrow::utf8();
  }
  convert_options.strings_can_be_null = true;
  std::shared_ptr<::arrow::Table> csv_table;
  ReadTableFromCSVFile("delta_byte_array_expect.csv", convert_options, &csv_table);

  ::arrow::TableBatchReader csv_table_reader(*csv_table);
  csv_table_reader.set_chunksize(batch_size);

  std::shared_ptr<::arrow::RecordBatch> actual_batch, expected_batch;
  for (int i = 0; i < csv_table->num_rows() / batch_size; ++i) {
    ASSERT_OK(rb_reader->ReadNext(&actual_batch));
    ASSERT_OK(actual_batch->ValidateFull());
    ASSERT_OK(csv_table_reader.ReadNext(&expected_batch));
    ASSERT_NO_FATAL_FAILURE(::arrow::AssertBatchesEqual(*expected_batch, *actual_batch));
  }
  ASSERT_OK(rb_reader->ReadNext(&actual_batch));
  ASSERT_EQ(nullptr, actual_batch);
}

TEST_F(TestArrowReadDeltaEncoding, RequiredColumn) {
  std::shared_ptr<::arrow::Table> actual_table, expect_table;
  ReadTableFromParquetFile("delta_encoding_required_column.parquet", &actual_table);

  auto convert_options = ::arrow::csv::ConvertOptions::Defaults();
  convert_options.column_types = {{"c_customer_sk", ::arrow::int32()},
                                  {"c_current_cdemo_sk", ::arrow::int32()},
                                  {"c_current_hdemo_sk", ::arrow::int32()},
                                  {"c_current_addr_sk", ::arrow::int32()},
                                  {"c_first_shipto_date_sk", ::arrow::int32()},
                                  {"c_first_sales_date_sk", ::arrow::int32()},
                                  {"c_birth_day", ::arrow::int32()},
                                  {"c_birth_month", ::arrow::int32()},
                                  {"c_birth_year", ::arrow::int32()},
                                  {"c_customer_id", ::arrow::utf8()},
                                  {"c_salutation", ::arrow::utf8()},
                                  {"c_first_name", ::arrow::utf8()},
                                  {"c_last_name", ::arrow::utf8()},
                                  {"c_preferred_cust_flag", ::arrow::utf8()},
                                  {"c_birth_country", ::arrow::utf8()},
                                  {"c_login", ::arrow::utf8()},
                                  {"c_email_address", ::arrow::utf8()},
                                  {"c_last_review_date", ::arrow::utf8()}};
  ReadTableFromCSVFile("delta_encoding_required_column_expect.csv", convert_options,
                       &expect_table);
  ::arrow::AssertTablesEqual(*actual_table, *expect_table, false);
}

TEST_F(TestArrowReadDeltaEncoding, OptionalColumn) {
  std::shared_ptr<::arrow::Table> actual_table, expect_table;
  ReadTableFromParquetFile("delta_encoding_optional_column.parquet", &actual_table);

  auto convert_options = ::arrow::csv::ConvertOptions::Defaults();
  convert_options.column_types = {{"c_customer_sk", ::arrow::int64()},
                                  {"c_current_cdemo_sk", ::arrow::int64()},
                                  {"c_current_hdemo_sk", ::arrow::int64()},
                                  {"c_current_addr_sk", ::arrow::int64()},
                                  {"c_first_shipto_date_sk", ::arrow::int64()},
                                  {"c_first_sales_date_sk", ::arrow::int64()},
                                  {"c_birth_day", ::arrow::int64()},
                                  {"c_birth_month", ::arrow::int64()},
                                  {"c_birth_year", ::arrow::int64()},
                                  {"c_customer_id", ::arrow::utf8()},
                                  {"c_salutation", ::arrow::utf8()},
                                  {"c_first_name", ::arrow::utf8()},
                                  {"c_last_name", ::arrow::utf8()},
                                  {"c_preferred_cust_flag", ::arrow::utf8()},
                                  {"c_birth_country", ::arrow::utf8()},
                                  {"c_login", ::arrow::utf8()},
                                  {"c_email_address", ::arrow::utf8()},
                                  {"c_last_review_date", ::arrow::utf8()}};
  convert_options.strings_can_be_null = true;
  ReadTableFromCSVFile("delta_encoding_optional_column_expect.csv", convert_options,
                       &expect_table);
  ::arrow::AssertTablesEqual(*actual_table, *expect_table, false);
}
#else
TEST(TestArrowReadDeltaEncoding, DeltaBinaryPacked) {
  GTEST_SKIP() << "Test needs CSV reader";
}

TEST(TestArrowReadDeltaEncoding, DeltaByteArray) {
  GTEST_SKIP() << "Test needs CSV reader";
}

TEST(TestArrowReadDeltaEncoding, IncrementalDecodeDeltaByteArray) {
  GTEST_SKIP() << "Test needs CSV reader";
}

TEST(TestArrowReadDeltaEncoding, RequiredColumn) {
  GTEST_SKIP() << "Test needs CSV reader";
}

TEST(TestArrowReadDeltaEncoding, OptionalColumn) {
  GTEST_SKIP() << "Test needs CSV reader";
}

#endif

struct NestedFilterTestCase {
  std::shared_ptr<::arrow::DataType> write_schema;
  std::vector<int> indices_to_read;
  std::shared_ptr<::arrow::DataType> expected_schema;
  std::string write_data;
  std::string read_data;

  // For Valgrind
  friend std::ostream& operator<<(std::ostream& os, const NestedFilterTestCase& param) {
    os << "NestedFilterTestCase{write_schema = " << param.write_schema->ToString() << "}";
    return os;
  }
};
class TestNestedSchemaFilteredReader
    : public ::testing::TestWithParam<NestedFilterTestCase> {};

TEST_P(TestNestedSchemaFilteredReader, ReadWrite) {
  std::shared_ptr<::arrow::io::BufferOutputStream> sink = CreateOutputStream();
  auto write_props = WriterProperties::Builder().build();
  std::shared_ptr<::arrow::Array> array =
      ArrayFromJSON(GetParam().write_schema, GetParam().write_data);

  ASSERT_OK_NO_THROW(
      WriteTable(**Table::FromRecordBatches({::arrow::RecordBatch::Make(
                     ::arrow::schema({::arrow::field("col", array->type())}),
                     array->length(), {array})}),
                 ::arrow::default_memory_pool(), sink, /*chunk_size=*/100, write_props,
                 ArrowWriterProperties::Builder().store_schema()->build()));
  std::shared_ptr<::arrow::Buffer> buffer;
  ASSERT_OK_AND_ASSIGN(buffer, sink->Finish());

  std::unique_ptr<FileReader> reader;
  FileReaderBuilder builder;
  ASSERT_OK_NO_THROW(builder.Open(std::make_shared<BufferReader>(buffer)));
  ASSERT_OK(builder.properties(default_arrow_reader_properties())->Build(&reader));
  ASSERT_OK_AND_ASSIGN(auto read_table, reader->ReadTable(GetParam().indices_to_read));

  std::shared_ptr<::arrow::Array> expected =
      ArrayFromJSON(GetParam().expected_schema, GetParam().read_data);
  AssertArraysEqual(*read_table->column(0)->chunk(0), *expected, /*verbose=*/true);
}

std::vector<NestedFilterTestCase> GenerateListFilterTestCases() {
  auto struct_type = ::arrow::struct_(
      {::arrow::field("a", ::arrow::int64()), ::arrow::field("b", ::arrow::int64())});

  constexpr auto kWriteData = R"([[{"a": 1, "b": 2}]])";
  constexpr auto kReadData = R"([[{"a": 1}]])";

  std::vector<NestedFilterTestCase> cases;
  auto first_selected_type = ::arrow::struct_({struct_type->field(0)});
  cases.push_back({::arrow::list(struct_type),
                   /*indices=*/{0}, ::arrow::list(first_selected_type), kWriteData,
                   kReadData});
  cases.push_back({::arrow::large_list(struct_type),
                   /*indices=*/{0}, ::arrow::large_list(first_selected_type), kWriteData,
                   kReadData});
  cases.push_back({::arrow::fixed_size_list(struct_type, /*list_size=*/1),
                   /*indices=*/{0},
                   ::arrow::fixed_size_list(first_selected_type, /*list_size=*/1),
                   kWriteData, kReadData});
  return cases;
}

INSTANTIATE_TEST_SUITE_P(ListFilteredReads, TestNestedSchemaFilteredReader,
                         ::testing::ValuesIn(GenerateListFilterTestCases()));

std::vector<NestedFilterTestCase> GenerateNestedStructFilteredTestCases() {
  using ::arrow::field;
  using ::arrow::struct_;
  auto struct_type = struct_(
      {field("t1", struct_({field("a", ::arrow::int64()), field("b", ::arrow::int64())})),
       field("t2", ::arrow::int64())});

  constexpr auto kWriteData = R"([{"t1": {"a": 1, "b":2}, "t2": 3}])";

  std::vector<NestedFilterTestCase> cases;
  auto selected_type = ::arrow::struct_(
      {field("t1", struct_({field("a", ::arrow::int64())})), struct_type->field(1)});
  cases.push_back({struct_type,
                   /*indices=*/{0, 2}, selected_type, kWriteData,
                   /*expected=*/R"([{"t1": {"a": 1}, "t2": 3}])"});
  selected_type = ::arrow::struct_(
      {field("t1", struct_({field("b", ::arrow::int64())})), struct_type->field(1)});

  cases.push_back({struct_type,
                   /*indices=*/{1, 2}, selected_type, kWriteData,
                   /*expected=*/R"([{"t1": {"b": 2}, "t2": 3}])"});

  return cases;
}

INSTANTIATE_TEST_SUITE_P(StructFilteredReads, TestNestedSchemaFilteredReader,
                         ::testing::ValuesIn(GenerateNestedStructFilteredTestCases()));

std::vector<NestedFilterTestCase> GenerateMapFilteredTestCases() {
  using ::arrow::field;
  using ::arrow::struct_;
  auto map_type = std::static_pointer_cast<::arrow::MapType>(::arrow::map(
      struct_({field("a", ::arrow::int64()), field("b", ::arrow::int64())}),
      struct_({field("c", ::arrow::int64()), field("d", ::arrow::int64())})));

  constexpr auto kWriteData = R"([[[{"a": 0, "b": 1}, {"c": 2, "d": 3}]]])";
  std::vector<NestedFilterTestCase> cases;
  // Remove the value element completely converts to a list of struct.
  cases.push_back(
      {map_type,
       /*indices=*/{0, 1},
       /*selected_type=*/
       ::arrow::list(field("col", struct_({map_type->key_field()}), /*nullable=*/false)),
       kWriteData, /*expected_data=*/R"([[{"key": {"a": 0, "b":1}}]])"});
  // The "col" field name below comes from how naming is done when writing out the
  // array (it is assigned the column name col.

  // Removing the full key converts to a list of struct.
  cases.push_back(
      {map_type,
       /*indices=*/{3},
       /*selected_type=*/
       ::arrow::list(field(
           "col", struct_({field("value", struct_({field("d", ::arrow::int64())}))}),
           /*nullable=*/false)),
       kWriteData, /*expected_data=*/R"([[{"value": {"d": 3}}]])"});
  // Selecting the full key and a value maintains the map
  cases.push_back(
      {map_type, /*indices=*/{0, 1, 2},
       /*selected_type=*/
       ::arrow::map(map_type->key_type(), struct_({field("c", ::arrow::int64())})),
       kWriteData, /*expected=*/R"([[[{"a": 0, "b": 1}, {"c": 2}]]])"});

  // Selecting the partial key (with some part of the value converts to
  // list of structs (because the key might no longer be unique).
  cases.push_back(
      {map_type, /*indices=*/{1, 2, 3},
       /*selected_type=*/
       ::arrow::list(field("col",
                           struct_({field("key", struct_({field("b", ::arrow::int64())}),
                                          /*nullable=*/false),
                                    map_type->item_field()}),
                           /*nullable=*/false)),
       kWriteData, /*expected=*/R"([[{"key":{"b": 1}, "value": {"c": 2, "d": 3}}]])"});

  return cases;
}

INSTANTIATE_TEST_SUITE_P(MapFilteredReads, TestNestedSchemaFilteredReader,
                         ::testing::ValuesIn(GenerateMapFilteredTestCases()));

template <typename TestType>
class TestIntegerAnnotateDecimalTypeParquetIO : public TestParquetIO<TestType> {
 public:
  void WriteColumn(const std::shared_ptr<Array>& values) {
    auto arrow_schema = ::arrow::schema({::arrow::field("a", values->type())});

    parquet::WriterProperties::Builder builder;
    // Allow small decimals to be stored as int32 or int64.
    auto writer_properties = builder.enable_store_decimal_as_integer()->build();
    std::shared_ptr<SchemaDescriptor> parquet_schema;
    ASSERT_OK_NO_THROW(ToParquetSchema(arrow_schema.get(), *writer_properties,
                                       *default_arrow_writer_properties(),
                                       &parquet_schema));

    this->sink_ = CreateOutputStream();
    auto schema_node = std::static_pointer_cast<GroupNode>(parquet_schema->schema_root());

    std::unique_ptr<FileWriter> writer;
    ASSERT_OK_NO_THROW(FileWriter::Make(
        ::arrow::default_memory_pool(),
        ParquetFileWriter::Open(this->sink_, schema_node, writer_properties),
        arrow_schema, default_arrow_writer_properties(), &writer));
    ASSERT_OK_NO_THROW(writer->NewRowGroup());
    ASSERT_OK_NO_THROW(writer->WriteColumnChunk(*values));
    ASSERT_OK_NO_THROW(writer->Close());
  }

  void ReadAndCheckSingleDecimalColumnFile(const Array& values) {
    std::shared_ptr<Array> out;
    std::unique_ptr<FileReader> reader;
    this->ReaderFromSink(&reader);
    this->ReadSingleColumnFile(std::move(reader), &out);

    // Reader always read values as DECIMAL128 type
    ASSERT_EQ(out->type()->id(), ::arrow::Type::DECIMAL128);

    if (values.type()->id() == ::arrow::Type::DECIMAL128) {
      AssertArraysEqual(values, *out);
    } else {
      auto& expected_values = dynamic_cast<const ::arrow::Decimal256Array&>(values);
      auto& read_values = dynamic_cast<const ::arrow::Decimal128Array&>(*out);
      ASSERT_EQ(expected_values.length(), read_values.length());
      ASSERT_EQ(expected_values.null_count(), read_values.null_count());
      ASSERT_EQ(expected_values.length(), read_values.length());
      for (int64_t i = 0; i < expected_values.length(); ++i) {
        ASSERT_EQ(expected_values.IsNull(i), read_values.IsNull(i));
        if (!expected_values.IsNull(i)) {
          ASSERT_EQ(::arrow::Decimal256(expected_values.Value(i)).ToString(0),
                    ::arrow::Decimal128(read_values.Value(i)).ToString(0));
        }
      }
    }
  }
};

typedef ::testing::Types<
    Decimal128WithPrecisionAndScale<1>, Decimal128WithPrecisionAndScale<5>,
    Decimal128WithPrecisionAndScale<10>, Decimal128WithPrecisionAndScale<18>,
    Decimal256WithPrecisionAndScale<1>, Decimal256WithPrecisionAndScale<5>,
    Decimal256WithPrecisionAndScale<10>, Decimal256WithPrecisionAndScale<18>>
    DecimalTestTypes;

TYPED_TEST_SUITE(TestIntegerAnnotateDecimalTypeParquetIO, DecimalTestTypes);

TYPED_TEST(TestIntegerAnnotateDecimalTypeParquetIO, SingleNonNullableDecimalColumn) {
  std::shared_ptr<Array> values;
  ASSERT_OK(NonNullArray<TypeParam>(SMALL_SIZE, &values));
  ASSERT_NO_FATAL_FAILURE(this->WriteColumn(values));
  ASSERT_NO_FATAL_FAILURE(this->ReadAndCheckSingleDecimalColumnFile(*values));
}

TYPED_TEST(TestIntegerAnnotateDecimalTypeParquetIO, SingleNullableDecimalColumn) {
  std::shared_ptr<Array> values;
  ASSERT_OK(NullableArray<TypeParam>(SMALL_SIZE, SMALL_SIZE / 2, kDefaultSeed, &values));
  ASSERT_NO_FATAL_FAILURE(this->WriteColumn(values));
  ASSERT_NO_FATAL_FAILURE(this->ReadAndCheckSingleDecimalColumnFile(*values));
}

template <typename TestType>
class TestIntegerAnnotateSmallestDecimalTypeParquetIO
    : public TestIntegerAnnotateDecimalTypeParquetIO<TestType> {
 public:
  void ReadAndCheckSingleDecimalColumnFile(const Array& values) {
    ArrowReaderProperties properties = default_arrow_reader_properties();
    properties.set_smallest_decimal_enabled(true);

    std::shared_ptr<Array> out;
    std::unique_ptr<FileReader> reader;
    this->ReaderFromSink(&reader, properties);
    this->ReadSingleColumnFile(std::move(reader), &out);

    if (values.type()->id() == out->type()->id()) {
      AssertArraysEqual(values, *out);
    } else {
      auto decimal_type = checked_pointer_cast<::arrow::DecimalType>(values.type());

      ASSERT_OK_AND_ASSIGN(
          const auto expected_values,
          ::arrow::compute::Cast(values, ::arrow::decimal256(decimal_type->precision(),
                                                             decimal_type->scale())));
      ASSERT_OK_AND_ASSIGN(
          const auto out_values,
          ::arrow::compute::Cast(*out, ::arrow::decimal256(decimal_type->precision(),
                                                           decimal_type->scale())));

      ASSERT_EQ(expected_values->length(), out_values->length());
      ASSERT_EQ(expected_values->null_count(), out_values->null_count());
      ASSERT_TRUE(expected_values->Equals(*out_values));
    }
  }
};

using SmallestDecimalTestTypes = ::testing::Types<
    Decimal32WithPrecisionAndScale<9>, Decimal64WithPrecisionAndScale<9>,
    Decimal64WithPrecisionAndScale<18>, Decimal128WithPrecisionAndScale<9>,
    Decimal128WithPrecisionAndScale<18>, Decimal256WithPrecisionAndScale<9>,
    Decimal256WithPrecisionAndScale<18>>;

TYPED_TEST_SUITE(TestIntegerAnnotateSmallestDecimalTypeParquetIO,
                 SmallestDecimalTestTypes);

TYPED_TEST(TestIntegerAnnotateSmallestDecimalTypeParquetIO,
           SingleNonNullableDecimalColumn) {
  std::shared_ptr<Array> values;
  ASSERT_OK(NonNullArray<TypeParam>(SMALL_SIZE, &values));
  ASSERT_NO_FATAL_FAILURE(this->WriteColumn(values));
  ASSERT_NO_FATAL_FAILURE(this->ReadAndCheckSingleDecimalColumnFile(*values));
}

TYPED_TEST(TestIntegerAnnotateSmallestDecimalTypeParquetIO, SingleNullableDecimalColumn) {
  std::shared_ptr<Array> values;
  ASSERT_OK(NullableArray<TypeParam>(SMALL_SIZE, SMALL_SIZE / 2, kDefaultSeed, &values));
  ASSERT_NO_FATAL_FAILURE(this->WriteColumn(values));
  ASSERT_NO_FATAL_FAILURE(this->ReadAndCheckSingleDecimalColumnFile(*values));
}

template <typename TestType>
class TestBufferedParquetIO : public TestParquetIO<TestType> {
 public:
  void WriteBufferedFile(const std::shared_ptr<Array>& values, int64_t batch_size,
                         int* num_row_groups) {
    std::shared_ptr<GroupNode> schema =
        MakeSimpleSchema(*values->type(), Repetition::OPTIONAL);
    SchemaDescriptor descriptor;
    ASSERT_NO_THROW(descriptor.Init(schema));
    std::shared_ptr<::arrow::Schema> arrow_schema;
    ArrowReaderProperties props;
    ASSERT_OK_NO_THROW(FromParquetSchema(&descriptor, props, &arrow_schema));

    std::unique_ptr<FileWriter> writer;
    ASSERT_OK_NO_THROW(FileWriter::Make(::arrow::default_memory_pool(),
                                        this->MakeWriter(schema), arrow_schema,
                                        default_arrow_writer_properties(), &writer));
    *num_row_groups = 0;
    for (int i = 0; i < 4; i++) {
      if (i % 2 == 0) {
        ASSERT_OK_NO_THROW(writer->NewBufferedRowGroup());
        (*num_row_groups)++;
      }
      std::shared_ptr<Array> sliced_array = values->Slice(i * batch_size, batch_size);
      std::vector<std::shared_ptr<Array>> arrays = {sliced_array};
      auto batch = ::arrow::RecordBatch::Make(arrow_schema, batch_size, arrays);
      ASSERT_OK_NO_THROW(writer->WriteRecordBatch(*batch));
    }
    ASSERT_OK_NO_THROW(writer->Close());
  }

  void ReadAndCheckSingleColumnFile(const Array& values, int num_row_groups) {
    std::shared_ptr<Array> out;

    std::unique_ptr<FileReader> reader;
    this->ReaderFromSink(&reader);
    ASSERT_EQ(num_row_groups, reader->num_row_groups());

    this->ReadSingleColumnFile(std::move(reader), &out);
    AssertArraysEqual(values, *out);
  }

  void ReadAndCheckSingleColumnTable(const std::shared_ptr<Array>& values,
                                     int num_row_groups) {
    std::shared_ptr<::arrow::Table> out;
    std::unique_ptr<FileReader> reader;
    this->ReaderFromSink(&reader);
    ASSERT_EQ(num_row_groups, reader->num_row_groups());

    this->ReadTableFromFile(std::move(reader), &out);
    ASSERT_EQ(1, out->num_columns());
    ASSERT_EQ(values->length(), out->num_rows());

    std::shared_ptr<ChunkedArray> chunked_array = out->column(0);
    ASSERT_EQ(1, chunked_array->num_chunks());
    auto result = chunked_array->chunk(0);

    AssertArraysEqual(*values, *result);
  }
};

TYPED_TEST_SUITE(TestBufferedParquetIO, TestTypes);

TYPED_TEST(TestBufferedParquetIO, SingleColumnOptionalBufferedWriteSmall) {
  constexpr int64_t batch_size = SMALL_SIZE / 4;
  std::shared_ptr<Array> values;
  ASSERT_OK(NullableArray<TypeParam>(SMALL_SIZE, 10, kDefaultSeed, &values));
  int num_row_groups = 0;
  this->WriteBufferedFile(values, batch_size, &num_row_groups);
  ASSERT_NO_FATAL_FAILURE(this->ReadAndCheckSingleColumnFile(*values, num_row_groups));
}

TYPED_TEST(TestBufferedParquetIO, SingleColumnOptionalBufferedWriteLarge) {
  constexpr int64_t batch_size = LARGE_SIZE / 4;
  std::shared_ptr<Array> values;
  ASSERT_OK(NullableArray<TypeParam>(LARGE_SIZE, 100, kDefaultSeed, &values));
  int num_row_groups = 0;
  this->WriteBufferedFile(values, batch_size, &num_row_groups);
  ASSERT_NO_FATAL_FAILURE(this->ReadAndCheckSingleColumnTable(values, num_row_groups));
}

TEST(TestArrowReadWrite, WriteAndReadRecordBatch) {
  auto pool = ::arrow::default_memory_pool();
  auto sink = CreateOutputStream();
  // Limit the max number of rows in a row group to 10
  auto writer_properties = WriterProperties::Builder()
                               .max_row_group_length(10)
                               ->disable_write_page_index()
                               ->build();
  auto arrow_writer_properties = default_arrow_writer_properties();

  // Prepare schema
  auto schema = ::arrow::schema(
      {::arrow::field("a", ::arrow::int64()),
       ::arrow::field("b", ::arrow::struct_({::arrow::field("b1", ::arrow::int64()),
                                             ::arrow::field("b2", ::arrow::utf8())})),
       ::arrow::field("c", ::arrow::utf8())});
  std::shared_ptr<SchemaDescriptor> parquet_schema;
  ASSERT_OK_NO_THROW(ToParquetSchema(schema.get(), *writer_properties,
                                     *arrow_writer_properties, &parquet_schema));
  auto schema_node = std::static_pointer_cast<GroupNode>(parquet_schema->schema_root());

  // Prepare data
  auto record_batch = ::arrow::RecordBatchFromJSON(schema, R"([
      [1,    {"b1": -3,   "b2": "1"   }, "alfa"],
      [null, {"b1": null, "b2": "22"  }, "alfa"],
      [3,    {"b1": -2,   "b2": "333" }, "beta"],
      [null, {"b1": null, "b2": null  }, "gama"],
      [5,    {"b1": -1,   "b2": "-333"}, null  ],
      [6,    {"b1": null, "b2": "-22" }, "alfa"],
      [7,    {"b1": 0,    "b2": "-1"  }, "beta"],
      [8,    {"b1": null, "b2": null  }, "beta"],
      [9,    {"b1": 1,    "b2": "0"   }, null  ],
      [null, {"b1": null, "b2": ""    }, "gama"],
      [11,   {"b1": 2,    "b2": "1234"}, "foo" ],
      [12,   {"b1": null, "b2": "4321"}, "bar" ]
    ])");

  // Create writer to write data via RecordBatch.
  auto writer = ParquetFileWriter::Open(sink, schema_node, writer_properties);
  std::unique_ptr<FileWriter> arrow_writer;
  ASSERT_OK(FileWriter::Make(pool, std::move(writer), record_batch->schema(),
                             arrow_writer_properties, &arrow_writer));
  // NewBufferedRowGroup() is not called explicitly and it will be called
  // inside WriteRecordBatch().
  ASSERT_OK_NO_THROW(arrow_writer->WriteRecordBatch(*record_batch));
  ASSERT_OK_NO_THROW(arrow_writer->Close());
  ASSERT_OK_AND_ASSIGN(auto buffer, sink->Finish());

  // Create reader with batch size specified.
  auto read_properties = default_arrow_reader_properties();
  read_properties.set_batch_size(record_batch->num_rows());
  auto reader = ParquetFileReader::Open(std::make_shared<BufferReader>(buffer));
  ASSERT_OK_AND_ASSIGN(auto arrow_reader,
                       FileReader::Make(pool, std::move(reader), read_properties));

  // Verify the single record batch has been sliced into two row groups by
  // WriterProperties::max_row_group_length().
  auto file_metadata = arrow_reader->parquet_reader()->metadata();
  int num_row_groups = file_metadata->num_row_groups();
  ASSERT_EQ(2, num_row_groups);
  ASSERT_EQ(10, file_metadata->RowGroup(0)->num_rows());
  ASSERT_EQ(2, file_metadata->RowGroup(1)->num_rows());

  // Verify that page index is not written.
  for (int i = 0; i < num_row_groups; ++i) {
    auto row_group_metadata = file_metadata->RowGroup(i);
    for (int j = 0; j < row_group_metadata->num_columns(); ++j) {
      auto column_metadata = row_group_metadata->ColumnChunk(j);
      EXPECT_FALSE(column_metadata->GetColumnIndexLocation().has_value());
      EXPECT_FALSE(column_metadata->GetOffsetIndexLocation().has_value());
    }
  }

  // Verify batch data read via RecordBatch
  ASSERT_OK_AND_ASSIGN(auto batch_reader,
                       arrow_reader->GetRecordBatchReader(Iota(num_row_groups)));
  std::shared_ptr<::arrow::RecordBatch> read_record_batch;
  ASSERT_OK(batch_reader->ReadNext(&read_record_batch));
  EXPECT_TRUE(record_batch->Equals(*read_record_batch));
}

TEST(TestArrowReadWrite, WriteRecordBatchNotProduceEmptyRowGroup) {
  // GH-39211: WriteRecordBatch should prevent from writing a empty row group
  // in the end of the file.
  auto pool = ::arrow::default_memory_pool();
  auto sink = CreateOutputStream();
  // Limit the max number of rows in a row group to 2
  auto writer_properties = WriterProperties::Builder().max_row_group_length(2)->build();
  auto arrow_writer_properties = default_arrow_writer_properties();

  // Prepare schema
  auto schema = ::arrow::schema({::arrow::field("a", ::arrow::int64())});
  std::shared_ptr<SchemaDescriptor> parquet_schema;
  ASSERT_OK_NO_THROW(ToParquetSchema(schema.get(), *writer_properties,
                                     *arrow_writer_properties, &parquet_schema));
  auto schema_node = std::static_pointer_cast<GroupNode>(parquet_schema->schema_root());

  auto gen = ::arrow::random::RandomArrayGenerator(/*seed=*/42);

  // Create writer to write data via RecordBatch.
  auto writer = ParquetFileWriter::Open(sink, schema_node, writer_properties);
  std::unique_ptr<FileWriter> arrow_writer;
  ASSERT_OK(FileWriter::Make(pool, std::move(writer), schema, arrow_writer_properties,
                             &arrow_writer));
  // NewBufferedRowGroup() is not called explicitly and it will be called
  // inside WriteRecordBatch().
  // Write 20 rows for two times
  for (int i = 0; i < 2; ++i) {
    auto record_batch =
        gen.BatchOf({::arrow::field("a", ::arrow::int64())}, /*length=*/20);
    ASSERT_OK_NO_THROW(arrow_writer->WriteRecordBatch(*record_batch));
  }
  ASSERT_OK_NO_THROW(arrow_writer->Close());
  ASSERT_OK_AND_ASSIGN(auto buffer, sink->Finish());

  auto file_metadata = arrow_writer->metadata();
  EXPECT_EQ(20, file_metadata->num_row_groups());
  for (int i = 0; i < 20; ++i) {
    EXPECT_EQ(2, file_metadata->RowGroup(i)->num_rows());
  }
}

TEST(TestArrowReadWrite, MultithreadedWrite) {
  const int num_columns = 20;
  const int num_rows = 1000;
  std::shared_ptr<Table> table;
  ASSERT_NO_FATAL_FAILURE(MakeDoubleTable(num_columns, num_rows, 1, &table));

  // Write columns in parallel in the buffered row group mode.
  auto sink = CreateOutputStream();
  auto write_props = WriterProperties::Builder()
                         .write_batch_size(100)
                         ->max_row_group_length(table->num_rows())
                         ->build();
  auto pool = ::arrow::default_memory_pool();
  auto arrow_properties = ArrowWriterProperties::Builder().set_use_threads(true)->build();
  PARQUET_ASSIGN_OR_THROW(
      auto writer, FileWriter::Open(*table->schema(), pool, sink, std::move(write_props),
                                    std::move(arrow_properties)));
  PARQUET_ASSIGN_OR_THROW(auto batch, table->CombineChunksToBatch(pool));
  ASSERT_OK_NO_THROW(writer->NewBufferedRowGroup());
  ASSERT_OK_NO_THROW(writer->WriteRecordBatch(*batch));
  ASSERT_OK_NO_THROW(writer->Close());
  ASSERT_OK_AND_ASSIGN(auto buffer, sink->Finish());

  // Read to verify the data.
  ASSERT_OK_AND_ASSIGN(auto reader,
                       OpenFile(std::make_shared<BufferReader>(buffer), pool));
  ASSERT_OK_AND_ASSIGN(auto result, reader->ReadTable());
  ASSERT_NO_FATAL_FAILURE(::arrow::AssertTablesEqual(*table, *result));
}

TEST(TestArrowReadWrite, FuzzReader) {
  using ::parquet::fuzzing::internal::FuzzReader;

  constexpr size_t kMaxFileSize = 1024 * 1024 * 1;

  auto check_bad_file = [&](const std::string& file_name) {
    SCOPED_TRACE(file_name);
    auto path = test::get_data_file(file_name, /*is_good=*/false);
    PARQUET_ASSIGN_OR_THROW(auto source, ::arrow::io::MemoryMappedFile::Open(
                                             path, ::arrow::io::FileMode::READ));
    PARQUET_ASSIGN_OR_THROW(auto buffer, source->Read(kMaxFileSize));
    auto s = FuzzReader(buffer->data(), buffer->size());
    ASSERT_NOT_OK(s);
  };

  auto check_good_file = [&](const std::string& file_name, bool expect_error = false) {
    SCOPED_TRACE(file_name);
    auto path = test::get_data_file(file_name, /*is_good=*/true);
    PARQUET_ASSIGN_OR_THROW(auto source, ::arrow::io::MemoryMappedFile::Open(
                                             path, ::arrow::io::FileMode::READ));
    PARQUET_ASSIGN_OR_THROW(auto buffer, source->Read(kMaxFileSize));
    auto s = FuzzReader(buffer->data(), buffer->size());
    if (expect_error) {
      ASSERT_NOT_OK(s);
    } else {
      ASSERT_OK(s);
    }
  };

  check_bad_file("PARQUET-1481.parquet");
  check_bad_file("ARROW-GH-41317.parquet");
  check_bad_file("ARROW-GH-41321.parquet");
  check_bad_file("ARROW-RS-GH-6229-LEVELS.parquet");
  check_bad_file("ARROW-RS-GH-6229-DICTHEADER.parquet");

  check_good_file("alltypes_plain.parquet");
  check_good_file("data_index_bloom_encoding_stats.parquet");
  check_good_file("data_index_bloom_encoding_with_length.parquet");
#ifdef PARQUET_REQUIRE_ENCRYPTION
  // Encrypted files in the testing repo should be ok, except those
  // that require external key material or an explicitly-supplied AAD.
  check_good_file("uniform_encryption.parquet.encrypted");
  check_good_file("encrypt_columns_and_footer_aad.parquet.encrypted");
  check_good_file("encrypt_columns_and_footer.parquet.encrypted");
  check_good_file("encrypt_columns_plaintext_footer.parquet.encrypted");
#else
  check_good_file("uniform_encryption.parquet.encrypted", /*expect_error=*/true);
#endif
}

// Test writing table with a closed writer, should not segfault (GH-37969).
TEST(TestArrowReadWrite, OperationsOnClosedWriter) {
  // A sample table, type and structure does not matter in this test case
  auto schema = ::arrow::schema({::arrow::field("letter", ::arrow::utf8())});
  auto table = ::arrow::Table::Make(
      schema, {::arrow::ArrayFromJSON(::arrow::utf8(), R"(["a", "b", "c"])")});

  auto sink = CreateOutputStream();
  ASSERT_OK_AND_ASSIGN(auto writer, parquet::arrow::FileWriter::Open(
                                        *schema, ::arrow::default_memory_pool(), sink,
                                        parquet::default_writer_properties(),
                                        parquet::default_arrow_writer_properties()));

  // Should be ok
  ASSERT_OK(writer->WriteTable(*table, 1));

  // Operations on closed writer are invalid
  ASSERT_OK(writer->Close());

  ASSERT_RAISES(Invalid, writer->NewRowGroup());
  ASSERT_RAISES(Invalid, writer->WriteColumnChunk(table->column(0), 0, 1));
  ASSERT_RAISES(Invalid, writer->NewBufferedRowGroup());
  ASSERT_OK_AND_ASSIGN(auto record_batch, table->CombineChunksToBatch());
  ASSERT_RAISES(Invalid, writer->WriteRecordBatch(*record_batch));
  ASSERT_RAISES(Invalid, writer->WriteTable(*table, 1));
}

TEST(TestArrowReadWrite, AllNulls) {
  auto schema = ::arrow::schema({::arrow::field("all_nulls", ::arrow::int8())});

  constexpr int64_t length = 3;
  ASSERT_OK_AND_ASSIGN(auto null_bitmap, ::arrow::AllocateEmptyBitmap(length));
  auto array_data = ::arrow::ArrayData::Make(
      ::arrow::int8(), length, {null_bitmap, /*values=*/nullptr}, /*null_count=*/length);
  auto array = ::arrow::MakeArray(array_data);
  auto record_batch = ::arrow::RecordBatch::Make(schema, length, {array});

  auto sink = CreateOutputStream();
  ASSERT_OK_AND_ASSIGN(auto writer, parquet::arrow::FileWriter::Open(
                                        *schema, ::arrow::default_memory_pool(), sink,
                                        parquet::default_writer_properties(),
                                        parquet::default_arrow_writer_properties()));
  ASSERT_OK(writer->WriteRecordBatch(*record_batch));
  ASSERT_OK(writer->Close());
  ASSERT_OK_AND_ASSIGN(auto buffer, sink->Finish());

  std::shared_ptr<::arrow::Table> read_table;
  ASSERT_OK_AND_ASSIGN(auto reader,
                       parquet::arrow::OpenFile(std::make_shared<BufferReader>(buffer),
                                                ::arrow::default_memory_pool()));
  ASSERT_OK(reader->ReadTable(&read_table));
  auto expected_table = ::arrow::Table::Make(
      schema, {::arrow::ArrayFromJSON(::arrow::int8(), R"([null, null, null])")});
  ASSERT_TRUE(expected_table->Equals(*read_table));
}

}  // namespace arrow
}  // namespace parquet
