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

#include "parquet/arrow/reader.h"

#include <algorithm>
#include <cstring>
#include <iterator>
#include <limits>
#include <memory>
#include <span>
#include <unordered_set>
#include <utility>
#include <vector>

#include "arrow/array.h"  // IWYU pragma: keep
#include "arrow/array/concatenate.h"
#include "arrow/buffer.h"
#include "arrow/extension_type.h"
#include "arrow/io/memory.h"
#include "arrow/memory_pool.h"
#include "arrow/record_batch.h"
#include "arrow/table.h"
#include "arrow/type.h"
#include "arrow/type_traits.h"
#include "arrow/util/async_generator.h"
#include "arrow/util/bit_run_reader.h"
#include "arrow/util/bit_util.h"
#include "arrow/util/future.h"
#include "arrow/util/iterator.h"
#include "arrow/util/logging_internal.h"
#include "arrow/util/parallel.h"
#include "arrow/util/range.h"
#include "arrow/util/tracing_internal.h"
#include "arrow/util/type_traits.h"

#include "parquet/arrow/reader_internal.h"
#include "parquet/column_reader.h"
#include "parquet/exception.h"
#include "parquet/file_reader.h"
#include "parquet/metadata.h"
#include "parquet/properties.h"
#include "parquet/schema.h"

using arrow::Array;
using arrow::ArrayData;
using arrow::BooleanArray;
using arrow::ChunkedArray;
using arrow::DataType;
using arrow::ExtensionType;
using arrow::Field;
using arrow::Future;
using arrow::Int32Array;
using arrow::ListArray;
using arrow::MemoryPool;
using arrow::RecordBatchReader;
using arrow::ResizableBuffer;
using arrow::Result;
using arrow::Status;
using arrow::StructArray;
using arrow::Table;
using arrow::TimestampArray;

using arrow::internal::checked_cast;
using arrow::internal::Iota;

// Help reduce verbosity
using ParquetReader = parquet::ParquetFileReader;

using parquet::internal::RecordReader;

namespace bit_util = arrow::bit_util;

namespace parquet::arrow {
namespace {

::arrow::Result<std::shared_ptr<ArrayData>> ChunksToSingle(const ChunkedArray& chunked,
                                                           MemoryPool* pool) {
  switch (chunked.num_chunks()) {
    case 0: {
      ARROW_ASSIGN_OR_RAISE(std::shared_ptr<Array> array,
                            ::arrow::MakeArrayOfNull(chunked.type(), 0, pool));
      return array->data();
    }
    case 1:
      return chunked.chunk(0)->data();
    default: {
      // GH-32723: A leaf reader can yield several chunks, e.g. one per row group for
      // dictionaries. Concatenate fails if the merged data overflows the type.
      ARROW_ASSIGN_OR_RAISE(std::shared_ptr<Array> array,
                            ::arrow::Concatenate(chunked.chunks(), pool));
      return array->data();
    }
  }
}

}  // namespace

class ColumnReaderImpl : public ColumnReader {
 public:
  virtual Status GetDefLevels(const int16_t** data, int64_t* length) = 0;
  virtual Status GetRepLevels(const int16_t** data, int64_t* length) = 0;
  virtual const std::shared_ptr<Field> field() = 0;

  ::arrow::Status NextBatch(int64_t batch_size,
                            std::shared_ptr<::arrow::ChunkedArray>* out) final {
    RETURN_NOT_OK(LoadBatch(batch_size));
    RETURN_NOT_OK(BuildArray(batch_size, out));
    for (int x = 0; x < (*out)->num_chunks(); x++) {
      RETURN_NOT_OK((*out)->chunk(x)->Validate());
    }
    return Status::OK();
  }

  virtual ::arrow::Status LoadBatch(int64_t num_records) = 0;

  virtual ::arrow::Status BuildArray(int64_t length_upper_bound,
                                     std::shared_ptr<::arrow::ChunkedArray>* out) = 0;
  virtual bool IsOrHasRepeatedChild() const = 0;
};

namespace {

std::shared_ptr<std::unordered_set<int>> VectorToSharedSet(
    const std::vector<int>& values) {
  std::shared_ptr<std::unordered_set<int>> result(new std::unordered_set<int>());
  result->insert(values.begin(), values.end());
  return result;
}

// Forward declaration
Status GetReader(const SchemaField& field, const std::shared_ptr<ReaderContext>& context,
                 std::unique_ptr<ColumnReaderImpl>* out);

// ----------------------------------------------------------------------
// Consume a logical batch across row groups. A selector advances by the
// requested count even on a short read. Only a zero read ends the batch.
template <typename Skip, typename Read>
Result<int64_t> ReadSelectedRecords(std::span<const RowSelector>* runs, int64_t* offset,
                                    int64_t batch_size, bool exact_reads, Skip skip,
                                    Read read) {
  int64_t selected = 0;
  while (selected < batch_size && !runs->empty()) {
    const auto run = runs->front();
    if (run.skip) {
      const int64_t skipped = skip(run.row_count);
      if (skipped != run.row_count) {
        return Status::Invalid("Expected to skip ", run.row_count, " rows, got ",
                               skipped);
      }
      *runs = runs->subspan(1);
      continue;
    }

    const int64_t requested = std::min(run.row_count - *offset, batch_size - selected);
    const int64_t count = read(requested);
    if (exact_reads && count != requested) {
      return Status::Invalid("Expected to read ", requested, " rows, got ", count);
    }
    *offset += requested;
    if (*offset == run.row_count) {
      *runs = runs->subspan(1);
      *offset = 0;
    }
    if (count == 0) break;
    selected += count;
  }
  return selected;
}

// FileReaderImpl forward declaration

class FileReaderImpl : public FileReader {
 public:
  FileReaderImpl(MemoryPool* pool, std::unique_ptr<ParquetFileReader> reader,
                 ArrowReaderProperties properties)
      : pool_(pool),
        reader_(std::move(reader)),
        reader_properties_(std::move(properties)) {}

  Status Init() {
    return SchemaManifest::Make(reader_->metadata()->schema(),
                                reader_->metadata()->key_value_metadata(),
                                reader_properties_, &manifest_);
  }

  FileColumnIteratorFactory SomeRowGroupsFactory(
      std::vector<int> row_groups,
      std::shared_ptr<const RowGroupSelections> selections = nullptr) {
    return [row_groups = std::make_shared<const std::vector<int>>(std::move(row_groups)),
            selections = std::move(selections)](int i, ParquetFileReader* reader) {
      return new FileColumnIterator(i, reader, row_groups, selections);
    };
  }

  FileColumnIteratorFactory AllRowGroupsFactory() {
    return SomeRowGroupsFactory(Iota(reader_->metadata()->num_row_groups()));
  }

  Status BoundsCheckColumn(int column) {
    if (column < 0 || column >= this->num_columns()) {
      return Status::Invalid("Column index out of bounds (got ", column,
                             ", should be "
                             "between 0 and ",
                             this->num_columns() - 1, ")");
    }
    return Status::OK();
  }

  Status BoundsCheckRowGroup(int row_group) {
    // row group indices check
    if (row_group < 0 || row_group >= num_row_groups()) {
      return Status::Invalid("Some index in row_group_indices is ", row_group,
                             ", which is either < 0 or >= num_row_groups(",
                             num_row_groups(), ")");
    }
    return Status::OK();
  }

  Status BoundsCheck(const std::vector<int>& row_groups,
                     const std::vector<int>& column_indices) {
    for (int i : row_groups) {
      RETURN_NOT_OK(BoundsCheckRowGroup(i));
    }
    for (int i : column_indices) {
      RETURN_NOT_OK(BoundsCheckColumn(i));
    }
    return Status::OK();
  }

  std::shared_ptr<RowGroupReader> RowGroup(int row_group_index) override;

  Result<std::shared_ptr<Table>> ReadTable(
      const std::vector<int>& column_indices) override {
    return ReadRowGroups(Iota(reader_->metadata()->num_row_groups()), column_indices);
  }

  Status GetFieldReaders(const std::vector<int>& column_indices,
                         const std::vector<int>& row_groups,
                         std::vector<std::shared_ptr<ColumnReaderImpl>>* out,
                         std::shared_ptr<::arrow::Schema>* out_schema,
                         std::vector<int>* out_field_indices,
                         std::shared_ptr<const RowGroupSelections> selections = nullptr) {
    // We only need to read schema fields which have columns indicated
    // in the indices vector
    ARROW_ASSIGN_OR_RAISE(std::vector<int> field_indices,
                          manifest_.GetFieldIndices(column_indices));

    auto ctx = std::make_shared<ReaderContext>();
    ctx->reader = reader_.get();
    ctx->pool = pool_;
    ctx->iterator_factory = SomeRowGroupsFactory(row_groups, std::move(selections));
    ctx->filter_leaves = true;
    ctx->included_leaves = VectorToSharedSet(column_indices);
    ctx->reader_properties = &reader_properties_;

    out->resize(field_indices.size());
    ::arrow::FieldVector out_fields(field_indices.size());
    for (size_t i = 0; i < out->size(); ++i) {
      std::unique_ptr<ColumnReaderImpl> reader;
      const int field_index = field_indices[i];
      // Should be covered by GetRecordBatchReader checks but
      // manifest_.schema_fields is a separate variable so be extra careful.
      if (ARROW_PREDICT_FALSE(field_index < 0 || static_cast<size_t>(field_index) >=
                                                     manifest_.schema_fields.size())) {
        return Status::Invalid("Column index out of bounds (got ", field_index,
                               ", should be "
                               "between 0 and ",
                               manifest_.schema_fields.size(), ")");
      }
      RETURN_NOT_OK(GetReader(manifest_.schema_fields[field_index], ctx, &reader));

      out_fields[i] = reader->field();
      out->at(i) = std::move(reader);
    }

    *out_schema = ::arrow::schema(std::move(out_fields), manifest_.schema_metadata);
    *out_field_indices = std::move(field_indices);
    return Status::OK();
  }

  Status GetColumn(int i, FileColumnIteratorFactory iterator_factory,
                   std::unique_ptr<ColumnReader>* out);

  Status GetColumn(int i, std::unique_ptr<ColumnReader>* out) override {
    return GetColumn(i, AllRowGroupsFactory(), out);
  }

  Status GetSchema(std::shared_ptr<::arrow::Schema>* out) override {
    return FromParquetSchema(reader_->metadata()->schema(), reader_properties_,
                             reader_->metadata()->key_value_metadata(), out);
  }

  Status ReadColumn(int field_index, const std::vector<int>& row_groups,
                    ColumnReader* reader, std::shared_ptr<ChunkedArray>* out) {
    BEGIN_PARQUET_CATCH_EXCEPTIONS
    // NextBatch()'s size is a number of records (rows), not leaf values, so use the
    // row group's own row count directly rather than some column's num_values().
    int64_t records_to_read = 0;
    for (auto row_group : row_groups) {
      records_to_read += reader_->metadata()->RowGroup(row_group)->num_rows();
    }
#ifdef ARROW_WITH_OPENTELEMETRY
    const auto& schema_field = manifest_.schema_fields[field_index];
    const std::string& field_name = schema_field.field->name();
    std::string phys_type;
    if (schema_field.is_leaf()) {
      phys_type = TypeToString(reader_->metadata()
                                   ->schema()
                                   ->Column(schema_field.column_index)
                                   ->physical_type());
    }
    ::arrow::util::tracing::Span span;
    START_SPAN(span, "parquet::arrow::read_column",
               {{"parquet.arrow.columnindex", field_index},
                {"parquet.arrow.columnname", field_name},
                {"parquet.arrow.physicaltype", phys_type},
                {"parquet.arrow.records_to_read", records_to_read}});
#endif
    return reader->NextBatch(records_to_read, out);
    END_PARQUET_CATCH_EXCEPTIONS
  }

  Status ReadColumn(int field_index, const std::vector<int>& row_groups,
                    std::shared_ptr<ChunkedArray>* out) {
    std::unique_ptr<ColumnReader> flat_column_reader;
    RETURN_NOT_OK(
        GetColumn(field_index, SomeRowGroupsFactory(row_groups), &flat_column_reader));
    return ReadColumn(field_index, row_groups, flat_column_reader.get(), out);
  }

  Status ReadColumn(int field_index, std::shared_ptr<ChunkedArray>* out) override {
    return ReadColumn(field_index, Iota(reader_->metadata()->num_row_groups()), out);
  }

  Result<std::shared_ptr<Table>> ReadTable() override {
    return ReadTable(Iota(reader_->metadata()->num_columns()));
  }

  Result<std::shared_ptr<Table>> ReadRowGroups(const std::vector<int>& row_groups,
                                               const std::vector<int>& indices) override;

  // Helper method used by ReadRowGroups - read the given row groups/columns, skipping
  // bounds checks and pre-buffering. Takes a shared_ptr to self to keep the reader
  // alive in async contexts.
  Future<std::shared_ptr<Table>> DecodeRowGroups(
      std::shared_ptr<FileReaderImpl> self, const std::vector<int>& row_groups,
      const std::vector<int>& column_indices, ::arrow::internal::Executor* cpu_executor);

  Result<std::shared_ptr<Table>> ReadRowGroups(
      const std::vector<int>& row_groups) override {
    return ReadRowGroups(row_groups, Iota(reader_->metadata()->num_columns()));
  }

  Result<std::shared_ptr<Table>> ReadRowGroup(
      int row_group_index, const std::vector<int>& column_indices) override {
    return ReadRowGroups({row_group_index}, column_indices);
  }

  Result<std::shared_ptr<Table>> ReadRowGroup(int i) override {
    return ReadRowGroup(i, Iota(reader_->metadata()->num_columns()));
  }

  Result<std::unique_ptr<RecordBatchReader>> GetRecordBatchReader(
      const std::vector<int>& row_group_indices,
      const std::vector<int>& column_indices) override;

  Result<std::unique_ptr<RecordBatchReader>> GetRecordBatchReaderWithSelection(
      const RowSelection& selection, const std::vector<int>& scan_groups,
      const std::vector<int>& column_indices, bool all_groups);

  Result<std::unique_ptr<RecordBatchReader>> GetRecordBatchReader(
      const std::vector<int>& row_groups, const std::vector<int>& column_indices,
      std::shared_ptr<RowGroupSelections> selections,
      std::optional<int64_t> selection_batch_size = std::nullopt);

  Result<std::unique_ptr<RecordBatchReader>> GetRecordBatchReader(
      const std::vector<int>& row_group_indices) override {
    return GetRecordBatchReader(row_group_indices,
                                Iota(reader_->metadata()->num_columns()));
  }

  Result<std::unique_ptr<RecordBatchReader>> GetRecordBatchReader() override {
    return GetRecordBatchReader(Iota(num_row_groups()),
                                Iota(reader_->metadata()->num_columns()));
  }

  ::arrow::Result<::arrow::AsyncGenerator<std::shared_ptr<::arrow::RecordBatch>>>
  GetRecordBatchGenerator(std::shared_ptr<FileReader> reader,
                          const std::vector<int> row_group_indices,
                          const std::vector<int> column_indices,
                          ::arrow::internal::Executor* cpu_executor,
                          int64_t rows_to_readahead) override;

  int num_columns() const { return reader_->metadata()->num_columns(); }

  ParquetFileReader* parquet_reader() const override { return reader_.get(); }

  int num_row_groups() const override { return reader_->metadata()->num_row_groups(); }

  void set_use_threads(bool use_threads) override {
    reader_properties_.set_use_threads(use_threads);
  }

  void set_batch_size(int64_t batch_size) override {
    reader_properties_.set_batch_size(batch_size);
  }

  const ArrowReaderProperties& properties() const override { return reader_properties_; }

  const SchemaManifest& manifest() const override { return manifest_; }

  Status ScanContents(std::vector<int> columns, const int32_t column_batch_size,
                      int64_t* num_rows) override {
    BEGIN_PARQUET_CATCH_EXCEPTIONS
    *num_rows = ScanFileContents(columns, column_batch_size, reader_.get());
    return Status::OK();
    END_PARQUET_CATCH_EXCEPTIONS
  }

  MemoryPool* pool_;
  std::unique_ptr<ParquetFileReader> reader_;
  ArrowReaderProperties reader_properties_;

  SchemaManifest manifest_;
};

class RowGroupRecordBatchReader : public ::arrow::RecordBatchReader {
 public:
  RowGroupRecordBatchReader(::arrow::RecordBatchIterator batches,
                            std::shared_ptr<::arrow::Schema> schema)
      : batches_(std::move(batches)), schema_(std::move(schema)) {}

  ~RowGroupRecordBatchReader() override {}

  Status ReadNext(std::shared_ptr<::arrow::RecordBatch>* out) override {
    return batches_.Next().Value(out);
  }

  std::shared_ptr<::arrow::Schema> schema() const override { return schema_; }

 private:
  ::arrow::Iterator<std::shared_ptr<::arrow::RecordBatch>> batches_;
  std::shared_ptr<::arrow::Schema> schema_;
};

class ColumnChunkReaderImpl : public ColumnChunkReader {
 public:
  ColumnChunkReaderImpl(FileReaderImpl* impl, int row_group_index, int column_index)
      : impl_(impl), column_index_(column_index), row_group_index_(row_group_index) {}

  Status Read(std::shared_ptr<::arrow::ChunkedArray>* out) override {
    return impl_->ReadColumn(column_index_, {row_group_index_}, out);
  }

 private:
  FileReaderImpl* impl_;
  int column_index_;
  int row_group_index_;
};

class RowGroupReaderImpl : public RowGroupReader {
 public:
  RowGroupReaderImpl(FileReaderImpl* impl, int row_group_index)
      : impl_(impl), row_group_index_(row_group_index) {}

  std::shared_ptr<ColumnChunkReader> Column(int column_index) override {
    return std::make_shared<ColumnChunkReaderImpl>(impl_, row_group_index_, column_index);
  }

  Status ReadTable(const std::vector<int>& column_indices,
                   std::shared_ptr<::arrow::Table>* out) override {
    ARROW_ASSIGN_OR_RAISE(*out, impl_->ReadRowGroup(row_group_index_, column_indices));
    return Status::OK();
  }

  Status ReadTable(std::shared_ptr<::arrow::Table>* out) override {
    ARROW_ASSIGN_OR_RAISE(*out, impl_->ReadRowGroup(row_group_index_));
    return Status::OK();
  }

 private:
  FileReaderImpl* impl_;
  int row_group_index_;
};

// ----------------------------------------------------------------------
// Column reader implementations

// Leaf reader is for primitive arrays and primitive children of nested arrays
class LeafReader : public ColumnReaderImpl {
 public:
  LeafReader(std::shared_ptr<ReaderContext> ctx, std::shared_ptr<Field> field,
             std::unique_ptr<FileColumnIterator> input,
             ::parquet::internal::LevelInfo leaf_info)
      : ctx_(std::move(ctx)),
        field_(std::move(field)),
        input_(std::move(input)),
        descr_(input_->descr()) {
    const auto type_id = field_->type()->id();
    // If binary-like, RecordReader is able to read directly as the concrete type
    // so as to avoid offset limitations.
    std::shared_ptr<DataType> type_for_reading =
        (::arrow::is_base_binary_like(type_id) || ::arrow::is_binary_view_like(type_id))
            ? field_->type()
            : nullptr;
    record_reader_ = RecordReader::Make({
        .descr = descr_,
        .leaf_info = leaf_info,
        .pool = ctx_->pool,
        .read_dictionary = field_->type()->id() == ::arrow::Type::DICTIONARY,
        .arrow_type = type_for_reading,
        .allow_levels_optimization = true,
    });
    if (auto* selections = input_->selections()) {
      runs_ = selections->runs;
      // A leading skip opens the first required group at its scan position.
      if (!runs_.empty() && runs_.front().skip) return;
    }
    NextRowGroup();
  }

  Status GetDefLevels(const int16_t** data, int64_t* length) final {
    *data = record_reader_->def_levels();
    *length = record_reader_->levels_position();
    return Status::OK();
  }

  Status GetRepLevels(const int16_t** data, int64_t* length) final {
    *data = record_reader_->rep_levels();
    *length = record_reader_->levels_position();
    return Status::OK();
  }

  bool IsOrHasRepeatedChild() const final { return false; }

  Status LoadBatch(int64_t records_to_read) final {
    BEGIN_PARQUET_CATCH_EXCEPTIONS
    out_ = nullptr;
    record_reader_->Reset();
    // Pre-allocation gives much better performance for flat columns
    record_reader_->Reserve(records_to_read);
    if (input_->selections()) {
      return LoadSelectedBatch(records_to_read);
    }
    const bool should_load_statistics = ctx_->reader_properties->should_load_statistics();
    int64_t num_target_row_groups = 0;
    while (records_to_read > 0) {
      if (!record_reader_->HasMoreData()) {
        break;
      }
      int64_t records_read = record_reader_->ReadRecords(records_to_read);
      records_to_read -= records_read;
      if (records_read == 0) {
        NextRowGroup();
      } else {
        num_target_row_groups++;
        // We can't mix multiple row groups when we load statistics
        // because statistics are associated with a row group. If we
        // want to mix multiple row groups and keep valid statistics,
        // we need to implement a statistics merge logic.
        if (should_load_statistics) {
          break;
        }
      }
    }
    RETURN_NOT_OK(TransferColumnData(
        record_reader_.get(),
        num_target_row_groups == 1 ? input_->column_chunk_metadata() : nullptr, field_,
        descr_, ctx_.get(), &out_));
    return Status::OK();
    END_PARQUET_CATCH_EXCEPTIONS
  }

  ::arrow::Status BuildArray(int64_t length_upper_bound,
                             std::shared_ptr<::arrow::ChunkedArray>* out) final {
    *out = out_;
    return Status::OK();
  }

  const std::shared_ptr<Field> field() override { return field_; }

 private:
  int64_t SkipAcrossRowGroups(int64_t count) {
    // Interior skips end in the current or the next selected group. Account
    // for pruned groups without opening their column chunks.
    const auto start = position_;
    const auto target = start + count;
    const int64_t next = input_->next_group_start();
    if (target >= next) {
      NextRowGroup();
      position_ = next;
    }
    if (record_reader_->HasMoreData() && position_ < target) {
      position_ += record_reader_->SkipRecords(target - position_);
    }
    return position_ - start;
  }

  int64_t ReadAcrossRowGroups(int64_t count) {
    int64_t read = 0;
    while (read < count && record_reader_->HasMoreData()) {
      const int64_t n = record_reader_->ReadRecords(count - read);
      if (n == 0) {
        // A select can cross only contiguous groups. A truncated column
        // must not borrow rows from the next group.
        if (position_ != input_->next_group_start()) {
          throw ParquetException("Unexpected end of column while reading selected rows");
        }
        NextRowGroup();
      } else {
        read += n;
        position_ += n;
      }
    }
    return read;
  }

  Status LoadSelectedBatch(int64_t records_to_read) {
    ARROW_RETURN_NOT_OK(ReadSelectedRecords(
        &runs_, &rows_in_run_, records_to_read, input_->selections()->exact_reads,
        [this](int64_t count) { return SkipAcrossRowGroups(count); },
        [this](int64_t count) { return ReadAcrossRowGroups(count); }));
    // Statistics describe the whole column chunk, not the selected rows.
    return TransferColumnData(record_reader_.get(), nullptr, field_, descr_, ctx_.get(),
                              &out_);
  }

  std::shared_ptr<ChunkedArray> out_;
  void NextRowGroup() {
    std::unique_ptr<PageReader> page_reader = input_->NextChunk();
    record_reader_->SetPageReader(std::move(page_reader));
  }

  std::shared_ptr<ReaderContext> ctx_;
  std::shared_ptr<Field> field_;
  std::unique_ptr<FileColumnIterator> input_;
  const ColumnDescriptor* descr_;
  std::shared_ptr<RecordReader> record_reader_;
  std::span<const RowSelector> runs_;
  int64_t position_ = 0;
  int64_t rows_in_run_ = 0;
};

// Column reader for extension arrays
class ExtensionReader : public ColumnReaderImpl {
 public:
  ExtensionReader(std::shared_ptr<Field> field,
                  std::unique_ptr<ColumnReaderImpl> storage_reader)
      : field_(std::move(field)), storage_reader_(std::move(storage_reader)) {}

  Status GetDefLevels(const int16_t** data, int64_t* length) override {
    return storage_reader_->GetDefLevels(data, length);
  }

  Status GetRepLevels(const int16_t** data, int64_t* length) override {
    return storage_reader_->GetRepLevels(data, length);
  }

  Status LoadBatch(int64_t number_of_records) final {
    return storage_reader_->LoadBatch(number_of_records);
  }

  Status BuildArray(int64_t length_upper_bound,
                    std::shared_ptr<ChunkedArray>* out) override {
    std::shared_ptr<ChunkedArray> storage;
    RETURN_NOT_OK(storage_reader_->BuildArray(length_upper_bound, &storage));
    *out = ExtensionType::WrapArray(field_->type(), storage);
    return Status::OK();
  }

  bool IsOrHasRepeatedChild() const final {
    return storage_reader_->IsOrHasRepeatedChild();
  }

  const std::shared_ptr<Field> field() override { return field_; }

 private:
  std::shared_ptr<Field> field_;
  std::unique_ptr<ColumnReaderImpl> storage_reader_;
};

template <typename IndexType>
class ListReader : public ColumnReaderImpl {
 public:
  ListReader(std::shared_ptr<ReaderContext> ctx, std::shared_ptr<Field> field,
             ::parquet::internal::LevelInfo level_info,
             std::unique_ptr<ColumnReaderImpl> child_reader)
      : ctx_(std::move(ctx)),
        field_(std::move(field)),
        level_info_(level_info),
        item_reader_(std::move(child_reader)) {}

  Status GetDefLevels(const int16_t** data, int64_t* length) override {
    return item_reader_->GetDefLevels(data, length);
  }

  Status GetRepLevels(const int16_t** data, int64_t* length) override {
    return item_reader_->GetRepLevels(data, length);
  }

  bool IsOrHasRepeatedChild() const final { return true; }

  Status LoadBatch(int64_t number_of_records) final {
    return item_reader_->LoadBatch(number_of_records);
  }

  virtual ::arrow::Result<std::shared_ptr<ChunkedArray>> AssembleArray(
      std::shared_ptr<ArrayData> data) {
    if (field_->type()->id() == ::arrow::Type::MAP) {
      // Error out if data is not map-compliant instead of aborting in MakeArray below
      RETURN_NOT_OK(::arrow::MapArray::ValidateChildData(data->child_data));
    }
    std::shared_ptr<Array> result = ::arrow::MakeArray(data);
    return std::make_shared<ChunkedArray>(result);
  }

  Status BuildArray(int64_t length_upper_bound,
                    std::shared_ptr<ChunkedArray>* out) override {
    const int16_t* def_levels;
    const int16_t* rep_levels;
    int64_t num_levels;
    RETURN_NOT_OK(item_reader_->GetDefLevels(&def_levels, &num_levels));
    RETURN_NOT_OK(item_reader_->GetRepLevels(&rep_levels, &num_levels));

    std::shared_ptr<ResizableBuffer> validity_buffer;
    ::parquet::internal::ValidityBitmapInputOutput validity_io;
    validity_io.values_read_upper_bound = length_upper_bound;
    if (field_->nullable()) {
      ARROW_ASSIGN_OR_RAISE(validity_buffer,
                            AllocateResizableBuffer(
                                bit_util::BytesForBits(length_upper_bound), ctx_->pool));
      validity_io.valid_bits = validity_buffer->mutable_data();
    }
    ARROW_ASSIGN_OR_RAISE(
        std::shared_ptr<ResizableBuffer> offsets_buffer,
        AllocateResizableBuffer(
            sizeof(IndexType) * std::max(int64_t{1}, length_upper_bound + 1),
            ctx_->pool));
    // Ensure zero initialization in case we have reached a zero length list (and
    // because first entry is always zero).
    IndexType* offset_data = reinterpret_cast<IndexType*>(offsets_buffer->mutable_data());
    offset_data[0] = 0;
    BEGIN_PARQUET_CATCH_EXCEPTIONS
    ::parquet::internal::DefRepLevelsToList(def_levels, rep_levels, num_levels,
                                            level_info_, &validity_io, offset_data);
    END_PARQUET_CATCH_EXCEPTIONS

    RETURN_NOT_OK(item_reader_->BuildArray(offset_data[validity_io.values_read], out));

    // Resize to actual number of elements returned.
    RETURN_NOT_OK(
        offsets_buffer->Resize((validity_io.values_read + 1) * sizeof(IndexType)));
    if (validity_buffer != nullptr) {
      RETURN_NOT_OK(
          validity_buffer->Resize(bit_util::BytesForBits(validity_io.values_read)));
      validity_buffer->ZeroPadding();
    }
    ARROW_ASSIGN_OR_RAISE(std::shared_ptr<ArrayData> item_chunk,
                          ChunksToSingle(**out, ctx_->pool));

    std::vector<std::shared_ptr<Buffer>> buffers{
        validity_io.null_count > 0 ? validity_buffer : nullptr, offsets_buffer};
    auto data = std::make_shared<ArrayData>(
        field_->type(),
        /*length=*/validity_io.values_read, std::move(buffers),
        std::vector<std::shared_ptr<ArrayData>>{item_chunk}, validity_io.null_count);

    ARROW_ASSIGN_OR_RAISE(*out, AssembleArray(std::move(data)));
    return Status::OK();
  }

  const std::shared_ptr<Field> field() override { return field_; }

 protected:
  std::shared_ptr<ReaderContext> ctx_;

 private:
  std::shared_ptr<Field> field_;
  ::parquet::internal::LevelInfo level_info_;
  std::unique_ptr<ColumnReaderImpl> item_reader_;
};

template <typename IndexType>
class PARQUET_NO_EXPORT ListViewReader : public ListReader<IndexType> {
 public:
  using ListReader<IndexType>::ListReader;

  ::arrow::Result<std::shared_ptr<ChunkedArray>> AssembleArray(
      std::shared_ptr<ArrayData> data) final {
    static_assert(::arrow::internal::IsOneOf<IndexType, int32_t, int64_t>::value);
    constexpr auto expected_type_id = std::is_same_v<IndexType, int32_t>
                                          ? ::arrow::Type::LIST_VIEW
                                          : ::arrow::Type::LARGE_LIST_VIEW;
    DCHECK_EQ(this->field()->type()->id(), expected_type_id);
    DCHECK_EQ(data->buffers.size(), 2);
    const auto* offsets = reinterpret_cast<const IndexType*>(data->buffers[1]->data());
    ARROW_ASSIGN_OR_RAISE(
        auto sizes_buffer,
        AllocateResizableBuffer(sizeof(IndexType) * data->length, this->ctx_->pool));
    auto* sizes = reinterpret_cast<IndexType*>(sizes_buffer->mutable_data());
    for (int64_t i = 0; i < data->length; ++i) {
      sizes[i] = offsets[i + 1] - offsets[i];
    }
    // ListReader produces length + 1 offsets; ListView stores one offset per slot.
    data->buffers[1] = ::arrow::SliceBuffer(std::move(data->buffers[1]), /*offset=*/0,
                                            sizeof(IndexType) * data->length);
    data->buffers.push_back(std::move(sizes_buffer));
    std::shared_ptr<Array> result = ::arrow::MakeArray(data);
    return std::make_shared<ChunkedArray>(std::move(result));
  }
};

class PARQUET_NO_EXPORT FixedSizeListReader : public ListReader<int32_t> {
 public:
  FixedSizeListReader(std::shared_ptr<ReaderContext> ctx, std::shared_ptr<Field> field,
                      ::parquet::internal::LevelInfo level_info,
                      std::unique_ptr<ColumnReaderImpl> child_reader)
      : ListReader(std::move(ctx), std::move(field), level_info,
                   std::move(child_reader)) {}
  ::arrow::Result<std::shared_ptr<ChunkedArray>> AssembleArray(
      std::shared_ptr<ArrayData> data) final {
    DCHECK_EQ(data->buffers.size(), 2);
    DCHECK_EQ(field()->type()->id(), ::arrow::Type::FIXED_SIZE_LIST);
    const auto& type = checked_cast<::arrow::FixedSizeListType&>(*field()->type());
    const auto* offsets = reinterpret_cast<const int32_t*>(data->buffers[1]->data());
    const int32_t list_size = type.list_size();
    auto validate_offsets = [&](int64_t start, int64_t length,
                                bool has_elements) -> Status {
      const int32_t expected_size = has_elements ? list_size : 0;
      std::span<const int32_t> run_offsets(offsets + start,
                                           static_cast<size_t>(length + 1));
      const auto first_invalid_offset = std::adjacent_find(
          run_offsets.begin(), run_offsets.end(),
          [&](int32_t left, int32_t right) { return right - left != expected_size; });
      if (first_invalid_offset != run_offsets.end()) {
        const int64_t x =
            start + std::distance(run_offsets.begin(), first_invalid_offset);
        const int32_t size = offsets[x + 1] - offsets[x];
        if (has_elements) {
          return Status::Invalid("Expected all lists to be of size=", list_size,
                                 " but index ", x + 1, " had size=", size);
        }
        return Status::Invalid("Expected null fixed-size list at index ", x + 1,
                               " to have no child values but had size=", size);
      }
      return Status::OK();
    };
    if (data->GetNullCount() != 0) {
      // Rebuild the child array run-by-run so null fixed-size list slots still
      // contribute list_size child values in the final layout.
      ::arrow::ArrayVector child_arrays;

      auto visit_run = [&](int64_t start, int64_t length, bool has_elements) -> Status {
        RETURN_NOT_OK(validate_offsets(start, length, has_elements));

        const int64_t child_length = length * list_size;
        // Valid runs reuse the decoded child slice; null runs materialize null
        // children to preserve the fixed-size list shape.
        if (!has_elements) {
          ARROW_ASSIGN_OR_RAISE(
              auto null_array,
              ::arrow::MakeArrayOfNull(type.value_type(), child_length, ctx_->pool));
          child_arrays.push_back(std::move(null_array));
          return Status::OK();
        }
        child_arrays.push_back(
            ::arrow::MakeArray(data->child_data[0]->Slice(offsets[start], child_length)));
        return Status::OK();
      };

      DCHECK_NE(data->buffers[0], nullptr);
      RETURN_NOT_OK(::arrow::internal::VisitBitRuns(
          data->buffers[0]->data(), data->offset, data->length, visit_run));

      // TODO(GH-50271): Build one padded child array directly instead of creating
      // one temporary Array/ArrayData per validity run and concatenating them.
      ARROW_ASSIGN_OR_RAISE(auto child_array_with_padding,
                            ::arrow::Concatenate(child_arrays, ctx_->pool));
      data->child_data[0] = child_array_with_padding->data();
    } else {
      RETURN_NOT_OK(validate_offsets(/*start=*/0, data->length, /*valid=*/true));
    }
    data->buffers.resize(1);
    std::shared_ptr<Array> result = ::arrow::MakeArray(data);
    return std::make_shared<ChunkedArray>(result);
  }
};

class PARQUET_NO_EXPORT StructReader : public ColumnReaderImpl {
 public:
  explicit StructReader(std::shared_ptr<ReaderContext> ctx,
                        std::shared_ptr<Field> filtered_field,
                        ::parquet::internal::LevelInfo level_info,
                        std::vector<std::unique_ptr<ColumnReaderImpl>> children)
      : ctx_(std::move(ctx)),
        filtered_field_(std::move(filtered_field)),
        level_info_(level_info),
        children_(std::move(children)) {
    // There could be a mix of children some might be repeated some might not be.
    // If possible use one that isn't since that will be guaranteed to have the least
    // number of levels to reconstruct a nullable bitmap.
    auto result = std::find_if(children_.begin(), children_.end(),
                               [](const std::unique_ptr<ColumnReaderImpl>& child) {
                                 return !child->IsOrHasRepeatedChild();
                               });
    if (result != children_.end()) {
      def_rep_level_child_ = result->get();
      has_repeated_child_ = false;
    } else if (!children_.empty()) {
      def_rep_level_child_ = children_.front().get();
      has_repeated_child_ = true;
    }
  }

  bool IsOrHasRepeatedChild() const final { return has_repeated_child_; }

  Status LoadBatch(int64_t records_to_read) override {
    for (const std::unique_ptr<ColumnReaderImpl>& reader : children_) {
      RETURN_NOT_OK(reader->LoadBatch(records_to_read));
    }
    return Status::OK();
  }
  Status BuildArray(int64_t length_upper_bound,
                    std::shared_ptr<ChunkedArray>* out) override;
  Status GetDefLevels(const int16_t** data, int64_t* length) override;
  Status GetRepLevels(const int16_t** data, int64_t* length) override;
  const std::shared_ptr<Field> field() override { return filtered_field_; }

 private:
  const std::shared_ptr<ReaderContext> ctx_;
  const std::shared_ptr<Field> filtered_field_;
  const ::parquet::internal::LevelInfo level_info_;
  const std::vector<std::unique_ptr<ColumnReaderImpl>> children_;
  ColumnReaderImpl* def_rep_level_child_ = nullptr;
  bool has_repeated_child_;
};

Status StructReader::GetDefLevels(const int16_t** data, int64_t* length) {
  *data = nullptr;
  if (children_.size() == 0) {
    *length = 0;
    return Status::Invalid("StructReader had no children");
  }

  // This method should only be called when this struct or one of its parents
  // are optional/repeated or it has a repeated child.
  // Meaning all children must have rep/def levels associated
  // with them.
  RETURN_NOT_OK(def_rep_level_child_->GetDefLevels(data, length));
  return Status::OK();
}

Status StructReader::GetRepLevels(const int16_t** data, int64_t* length) {
  *data = nullptr;
  if (children_.size() == 0) {
    *length = 0;
    return Status::Invalid("StructReader had no children");
  }

  // This method should only be called when this struct or one of its parents
  // are optional/repeated or it has repeated child.
  // Meaning all children must have rep/def levels associated
  // with them.
  RETURN_NOT_OK(def_rep_level_child_->GetRepLevels(data, length));
  return Status::OK();
}

Status StructReader::BuildArray(int64_t length_upper_bound,
                                std::shared_ptr<ChunkedArray>* out) {
  std::vector<std::shared_ptr<ArrayData>> children_array_data;
  std::shared_ptr<ResizableBuffer> null_bitmap;

  ::parquet::internal::ValidityBitmapInputOutput validity_io;
  validity_io.values_read_upper_bound = length_upper_bound;
  // This simplifies accounting below.
  validity_io.values_read = length_upper_bound;

  BEGIN_PARQUET_CATCH_EXCEPTIONS
  const int16_t* def_levels;
  const int16_t* rep_levels;
  int64_t num_levels;

  if (has_repeated_child_) {
    ARROW_ASSIGN_OR_RAISE(
        null_bitmap,
        AllocateResizableBuffer(bit_util::BytesForBits(length_upper_bound), ctx_->pool));
    validity_io.valid_bits = null_bitmap->mutable_data();
    RETURN_NOT_OK(GetDefLevels(&def_levels, &num_levels));
    RETURN_NOT_OK(GetRepLevels(&rep_levels, &num_levels));
    DefRepLevelsToBitmap(def_levels, rep_levels, num_levels, level_info_, &validity_io);
  } else if (filtered_field_->nullable()) {
    ARROW_ASSIGN_OR_RAISE(
        null_bitmap,
        AllocateResizableBuffer(bit_util::BytesForBits(length_upper_bound), ctx_->pool));
    validity_io.valid_bits = null_bitmap->mutable_data();
    RETURN_NOT_OK(GetDefLevels(&def_levels, &num_levels));
    DefLevelsToBitmap(def_levels, num_levels, level_info_, &validity_io);
  }

  // Ensure all values are initialized.
  if (null_bitmap) {
    RETURN_NOT_OK(null_bitmap->Resize(bit_util::BytesForBits(validity_io.values_read)));
    null_bitmap->ZeroPadding();
  }

  END_PARQUET_CATCH_EXCEPTIONS
  // Gather children arrays and def levels
  for (auto& child : children_) {
    std::shared_ptr<ChunkedArray> field;
    RETURN_NOT_OK(child->BuildArray(validity_io.values_read, &field));
    ARROW_ASSIGN_OR_RAISE(std::shared_ptr<ArrayData> array_data,
                          ChunksToSingle(*field, ctx_->pool));
    children_array_data.push_back(std::move(array_data));
  }

  if (!filtered_field_->nullable() && !has_repeated_child_) {
    validity_io.values_read = children_array_data.front()->length;
  }

  std::vector<std::shared_ptr<Buffer>> buffers{validity_io.null_count > 0 ? null_bitmap
                                                                          : nullptr};
  auto data =
      std::make_shared<ArrayData>(filtered_field_->type(),
                                  /*length=*/validity_io.values_read, std::move(buffers),
                                  std::move(children_array_data));
  std::shared_ptr<Array> result = ::arrow::MakeArray(data);

  *out = std::make_shared<ChunkedArray>(result);
  return Status::OK();
}

// ----------------------------------------------------------------------
// File reader implementation

Status GetReader(const SchemaField& field, const std::shared_ptr<Field>& arrow_field,
                 const std::shared_ptr<ReaderContext>& ctx,
                 std::unique_ptr<ColumnReaderImpl>* out) {
  BEGIN_PARQUET_CATCH_EXCEPTIONS

  auto type_id = arrow_field->type()->id();

  if (type_id == ::arrow::Type::EXTENSION) {
    auto storage_field = arrow_field->WithType(
        checked_cast<const ExtensionType&>(*arrow_field->type()).storage_type());
    RETURN_NOT_OK(GetReader(field, storage_field, ctx, out));
    if (*out) {
      auto storage_type = (*out)->field()->type();
      if (!storage_type->Equals(storage_field->type())) {
        return Status::Invalid(
            "Due to column pruning only part of an extension's storage type was loaded.  "
            "An extension type cannot be created without all of its fields");
      }
      *out = std::make_unique<ExtensionReader>(arrow_field, std::move(*out));
    }
    return Status::OK();
  }

  if (field.children.size() == 0) {
    if (!field.is_leaf()) {
      return Status::Invalid("Parquet non-leaf node has no children");
    }
    if (!ctx->IncludesLeaf(field.column_index)) {
      *out = nullptr;
      return Status::OK();
    }
    std::unique_ptr<FileColumnIterator> input(
        ctx->iterator_factory(field.column_index, ctx->reader));
    *out = std::make_unique<LeafReader>(ctx, arrow_field, std::move(input),
                                        field.level_info);
  } else if (type_id == ::arrow::Type::LIST || type_id == ::arrow::Type::MAP ||
             type_id == ::arrow::Type::FIXED_SIZE_LIST ||
             type_id == ::arrow::Type::LARGE_LIST ||
             type_id == ::arrow::Type::LIST_VIEW ||
             type_id == ::arrow::Type::LARGE_LIST_VIEW) {
    auto list_field = arrow_field;
    auto child = &field.children[0];
    std::unique_ptr<ColumnReaderImpl> child_reader;
    RETURN_NOT_OK(GetReader(*child, ctx, &child_reader));
    if (child_reader == nullptr) {
      *out = nullptr;
      return Status::OK();
    }

    // These two types might not be equal if there is column pruning occurred.
    // further down the stack.
    const std::shared_ptr<DataType> reader_child_type = child_reader->field()->type();
    // This should really never happen but was raised as a question on the code
    // review, this should  be pretty cheap check so leave it in.
    if (ARROW_PREDICT_FALSE(list_field->type()->num_fields() != 1)) {
      return Status::Invalid("expected exactly one child field for: ",
                             list_field->ToString());
    }
    const DataType& schema_child_type = *(list_field->type()->field(0)->type());
    if (type_id == ::arrow::Type::MAP) {
      if (reader_child_type->num_fields() != 2 ||
          !reader_child_type->field(0)->type()->Equals(
              *schema_child_type.field(0)->type())) {
        // This case applies if either key or value are completed filtered
        // out so we can take the type as is or the key was partially
        // so keeping it as a map no longer makes sence.
        list_field = list_field->WithType(::arrow::list(child_reader->field()));
      } else if (!reader_child_type->field(1)->type()->Equals(
                     *schema_child_type.field(1)->type())) {
        list_field = list_field->WithType(std::make_shared<::arrow::MapType>(
            reader_child_type->field(
                0),  // field 0 is unchanged based on previous if statement
            reader_child_type->field(1)));
      }
      // Map types are list<struct<key, value>> so use ListReader
      // for reconstruction.
      *out = std::make_unique<ListReader<int32_t>>(ctx, list_field, field.level_info,
                                                   std::move(child_reader));
    } else if (type_id == ::arrow::Type::LIST) {
      if (!reader_child_type->Equals(schema_child_type)) {
        list_field = list_field->WithType(::arrow::list(reader_child_type));
      }

      *out = std::make_unique<ListReader<int32_t>>(ctx, list_field, field.level_info,
                                                   std::move(child_reader));
    } else if (type_id == ::arrow::Type::LARGE_LIST) {
      if (!reader_child_type->Equals(schema_child_type)) {
        list_field = list_field->WithType(::arrow::large_list(reader_child_type));
      }

      *out = std::make_unique<ListReader<int64_t>>(ctx, list_field, field.level_info,
                                                   std::move(child_reader));
    } else if (type_id == ::arrow::Type::LIST_VIEW) {
      if (!reader_child_type->Equals(schema_child_type)) {
        list_field = list_field->WithType(::arrow::list_view(reader_child_type));
      }

      *out = std::make_unique<ListViewReader<int32_t>>(ctx, list_field, field.level_info,
                                                       std::move(child_reader));
    } else if (type_id == ::arrow::Type::LARGE_LIST_VIEW) {
      if (!reader_child_type->Equals(schema_child_type)) {
        list_field = list_field->WithType(::arrow::large_list_view(reader_child_type));
      }

      *out = std::make_unique<ListViewReader<int64_t>>(ctx, list_field, field.level_info,
                                                       std::move(child_reader));
    } else if (type_id == ::arrow::Type::FIXED_SIZE_LIST) {
      if (!reader_child_type->Equals(schema_child_type)) {
        auto& fixed_list_type =
            checked_cast<const ::arrow::FixedSizeListType&>(*list_field->type());
        int32_t list_size = fixed_list_type.list_size();
        list_field =
            list_field->WithType(::arrow::fixed_size_list(reader_child_type, list_size));
      }

      *out = std::make_unique<FixedSizeListReader>(ctx, list_field, field.level_info,
                                                   std::move(child_reader));
    } else {
      return Status::UnknownError("Unknown list type: ", field.field->ToString());
    }
  } else if (type_id == ::arrow::Type::STRUCT) {
    std::vector<std::shared_ptr<Field>> child_fields;
    int arrow_field_idx = 0;
    std::vector<std::unique_ptr<ColumnReaderImpl>> child_readers;
    for (const auto& child : field.children) {
      std::unique_ptr<ColumnReaderImpl> child_reader;
      RETURN_NOT_OK(GetReader(child, ctx, &child_reader));
      if (!child_reader) {
        arrow_field_idx++;
        // If all children were pruned, then we do not try to read this field
        continue;
      }
      std::shared_ptr<::arrow::Field> child_field = child.field;
      const DataType& reader_child_type = *child_reader->field()->type();
      const DataType& schema_child_type =
          *arrow_field->type()->field(arrow_field_idx++)->type();
      // These might not be equal if column pruning occurred.
      if (!schema_child_type.Equals(reader_child_type)) {
        child_field = child_field->WithType(child_reader->field()->type());
      }
      child_fields.push_back(std::move(child_field));
      child_readers.emplace_back(std::move(child_reader));
    }
    if (child_fields.empty()) {
      *out = nullptr;
      return Status::OK();
    }
    auto filtered_field =
        ::arrow::field(arrow_field->name(), ::arrow::struct_(child_fields),
                       arrow_field->nullable(), arrow_field->metadata());
    *out = std::make_unique<StructReader>(ctx, filtered_field, field.level_info,
                                          std::move(child_readers));
  } else {
    return Status::Invalid("Unsupported nested type: ", arrow_field->ToString());
  }
  return Status::OK();

  END_PARQUET_CATCH_EXCEPTIONS
}

Status GetReader(const SchemaField& field, const std::shared_ptr<ReaderContext>& ctx,
                 std::unique_ptr<ColumnReaderImpl>* out) {
  return GetReader(field, field.field, ctx, out);
}

}  // namespace

Result<std::unique_ptr<RecordBatchReader>> FileReaderImpl::GetRecordBatchReader(
    const std::vector<int>& row_groups, const std::vector<int>& column_indices) {
  return GetRecordBatchReader(row_groups, column_indices, nullptr);
}

RecordBatchReaderBuilder FileReader::GetRecordBatchReaderBuilder() {
  return RecordBatchReaderBuilder(*this);
}

RecordBatchReaderBuilder& RecordBatchReaderBuilder::WithRowGroups(
    std::vector<int> groups) {
  row_groups_ = std::move(groups);
  return *this;
}

RecordBatchReaderBuilder& RecordBatchReaderBuilder::WithProjection(
    std::vector<int> columns) {
  projection_ = std::move(columns);
  return *this;
}

RecordBatchReaderBuilder& RecordBatchReaderBuilder::WithRowSelection(
    RowSelection selection) {
  selection_ = std::move(selection);
  return *this;
}

Result<std::unique_ptr<RecordBatchReader>> RecordBatchReaderBuilder::Build() const {
  if (reader_.properties().batch_size() <= 0) {
    return Status::Invalid("Batch size must be positive");
  }
  if (!selection_ && !projection_) {
    return row_groups_ ? reader_.GetRecordBatchReader(*row_groups_)
                       : reader_.GetRecordBatchReader();
  }
  const auto default_groups =
      row_groups_ ? std::vector<int>{} : Iota(reader_.num_row_groups());
  const auto& groups = row_groups_ ? *row_groups_ : default_groups;
  if (!selection_) return reader_.GetRecordBatchReader(groups, *projection_);

  auto* impl = dynamic_cast<FileReaderImpl*>(&reader_);
  if (!impl)
    return Status::NotImplemented("Row selection is not implemented by this FileReader");
  const auto default_columns =
      projection_ ? std::vector<int>{} : Iota(impl->num_columns());
  return impl->GetRecordBatchReaderWithSelection(
      *selection_, groups, projection_ ? *projection_ : default_columns,
      !row_groups_.has_value());
}

Result<std::unique_ptr<RecordBatchReader>>
FileReaderImpl::GetRecordBatchReaderWithSelection(const RowSelection& selection,
                                                  const std::vector<int>& scan_groups,
                                                  const std::vector<int>& column_indices,
                                                  bool all_groups) {
  RETURN_NOT_OK(BoundsCheck(scan_groups, column_indices));
  auto runs = selection.selectors();
  if (runs.empty()) {
    return GetRecordBatchReader(std::vector<int>{}, column_indices);
  }

  auto metadata = reader_->metadata();
  int64_t scan_rows = 0;
  for (int rg : scan_groups) {
    const auto rows = metadata->RowGroup(rg)->num_rows();
    if (rows < 0 || rows > std::numeric_limits<int64_t>::max() - scan_rows) {
      return Status::Invalid("Invalid row count in selected row groups");
    }
    scan_rows += rows;
  }
  if (metadata->num_rows() < 0 ||
      ((all_groups || metadata->num_rows() == 0) && scan_rows != metadata->num_rows())) {
    return Status::Invalid("Row group row counts do not match the file row count");
  }
  if (metadata->num_rows() == 0) {
    return GetRecordBatchReader(std::vector<int>{}, column_indices);
  }
  const int64_t batch_size = std::min(properties().batch_size(), metadata->num_rows());
  if (!properties().should_load_statistics() && !column_indices.empty() &&
      runs.size() == 1 && !runs.front().skip && runs.front().row_count == scan_rows) {
    return GetRecordBatchReader(scan_groups, column_indices, nullptr, batch_size);
  }

  auto selections = std::make_shared<RowGroupSelections>();
  selections->num_rows = scan_rows;
  // Auto includes a trailing skip in the average but never executes it.
  constexpr int64_t kAutoThreshold = 32;
  selections->exact_reads =
      static_cast<int64_t>(runs.size()) > selection.total_row_count() / kAutoThreshold;
  if (runs.back().skip) runs = runs.first(runs.size() - 1);
  selections->runs.assign(runs.begin(), runs.end());
  selections->requested_rows = selection.row_count();
  if (column_indices.empty()) {
    return GetRecordBatchReader({}, column_indices, std::move(selections), batch_size);
  }

  int64_t used = 0;
  int64_t first_row = 0;
  std::vector<int> row_groups;
  for (int rg : scan_groups) {
    if (runs.empty()) break;
    const auto group_rows = metadata->RowGroup(rg)->num_rows();
    RowGroupSelection local;
    local.first_row = first_row;
    first_row += group_rows;
    std::vector<RowSelector> local_runs;
    int64_t row = 0;
    while (row < group_rows && !runs.empty()) {
      const auto run = runs.front();
      const int64_t count = std::min(run.row_count - used, group_rows - row);
      if (!run.skip) local.num_selected_rows += count;
      local_runs.push_back({count, run.skip});
      row += count;
      used += count;
      if (used == run.row_count) {
        runs = runs.subspan(1);
        used = 0;
      }
    }
    if (local.num_selected_rows > 0) {
      if (local_runs.back().skip) local_runs.pop_back();
      local.rows = std::make_shared<RowSelection>(local_runs);
      row_groups.push_back(rg);
      selections->groups.push_back(std::move(local));
    }
  }
  return GetRecordBatchReader(row_groups, column_indices, std::move(selections),
                              batch_size);
}

Result<std::unique_ptr<RecordBatchReader>> FileReaderImpl::GetRecordBatchReader(
    const std::vector<int>& row_groups, const std::vector<int>& column_indices,
    std::shared_ptr<RowGroupSelections> selections,
    std::optional<int64_t> selection_batch_size) {
  RETURN_NOT_OK(BoundsCheck(row_groups, column_indices));

  if (selections) {
    BEGIN_PARQUET_CATCH_EXCEPTIONS
    RowGroupSelection::BindReaders(reader_.get(), row_groups, column_indices,
                                   reader_properties_, &selections->groups);
    END_PARQUET_CATCH_EXCEPTIONS
  } else if (reader_properties_.pre_buffer()) {
    // PARQUET-1698/PARQUET-1820: pre-buffer row groups/column chunks if enabled
    BEGIN_PARQUET_CATCH_EXCEPTIONS
    reader_->PreBuffer(row_groups, column_indices, reader_properties_.io_context(),
                       reader_properties_.cache_options());
    END_PARQUET_CATCH_EXCEPTIONS
  }

  std::vector<std::shared_ptr<ColumnReaderImpl>> readers;
  std::shared_ptr<::arrow::Schema> batch_schema;
  std::vector<int> field_indices;
  RETURN_NOT_OK(GetFieldReaders(column_indices, row_groups, &readers, &batch_schema,
                                &field_indices, selections));

  if (readers.empty() && !selections) {
    // Just generate all batches right now; they're cheap since they have no columns.
    const int64_t batch_size = properties().batch_size();
    auto max_sized_batch =
        ::arrow::RecordBatch::Make(batch_schema, batch_size, ::arrow::ArrayVector{});

    ::arrow::RecordBatchVector batches;

    for (int row_group : row_groups) {
      int64_t num_rows = parquet_reader()->metadata()->RowGroup(row_group)->num_rows();

      batches.insert(batches.end(), static_cast<size_t>(num_rows / batch_size),
                     max_sized_batch);

      if (int64_t trailing_rows = num_rows % batch_size) {
        batches.push_back(max_sized_batch->Slice(0, trailing_rows));
      }
    }

    return std::make_unique<RowGroupRecordBatchReader>(
        ::arrow::MakeVectorIterator(std::move(batches)), std::move(batch_schema));
  }

  int64_t num_rows = selections ? selections->requested_rows : 0;
  if (!selections) {
    for (int row_group : row_groups) {
      num_rows += parquet_reader()->metadata()->RowGroup(row_group)->num_rows();
    }
  }

  std::span<const RowSelector> runs;
  if (selections && readers.empty()) runs = selections->runs;

  using ::arrow::RecordBatchIterator;

  // NB: This lambda will be invoked outside the scope of this call to
  // `GetRecordBatchReader()`, so it must capture `readers` and `batch_schema` by value.
  // `this` is a non-owning pointer so we are relying on the parent FileReader outliving
  // this RecordBatchReader.
  ::arrow::Iterator<RecordBatchIterator> batches = ::arrow::MakeFunctionIterator(
      [readers, batch_schema, selection_batch_size, num_rows, selections, runs,
       offset = int64_t{0}, available = selections ? selections->num_rows : 0,
       this]() mutable -> ::arrow::Result<RecordBatchIterator> {
        const int64_t request =
            std::min(selection_batch_size.value_or(properties().batch_size()), num_rows);
        num_rows -= request;
        if (request == 0) {
          return ::arrow::IterationTraits<RecordBatchIterator>::End();
        }
        if (readers.empty()) {
          // With no physical columns, row group counts are the only input.
          auto consume = [&](int64_t count) {
            const int64_t n = std::min(count, available);
            available -= n;
            return n;
          };
          ARROW_ASSIGN_OR_RAISE(auto length, ReadSelectedRecords(&runs, &offset, request,
                                                                 selections->exact_reads,
                                                                 consume, consume));
          if (length == 0) return ::arrow::IterationTraits<RecordBatchIterator>::End();
          return ::arrow::MakeVectorIterator(::arrow::RecordBatchVector{
              ::arrow::RecordBatch::Make(batch_schema, length, ::arrow::ArrayVector{})});
        }

        ::arrow::ChunkedArrayVector columns(readers.size());
        RETURN_NOT_OK(::arrow::internal::OptionalParallelFor(
            reader_properties_.use_threads(), static_cast<int>(readers.size()),
            [&](int i) { return readers[i]->NextBatch(request, &columns[i]); }));

        for (const auto& column : columns) {
          if (column == nullptr || column->length() == 0) {
            return ::arrow::IterationTraits<RecordBatchIterator>::End();
          }
        }

        // Check all columns has same row-size
        if (!columns.empty()) {
          int64_t row_size = columns[0]->length();
          for (size_t i = 1; i < columns.size(); ++i) {
            if (columns[i]->length() != row_size) {
              return ::arrow::Status::Invalid("columns do not have the same size");
            }
          }
        }

        auto table = ::arrow::Table::Make(batch_schema, std::move(columns));
        auto table_reader = std::make_shared<::arrow::TableBatchReader>(*table);

        // NB: explicitly preserve table so that table_reader doesn't outlive it
        return ::arrow::MakeFunctionIterator(
            [table, table_reader] { return table_reader->Next(); });
      });

  return std::make_unique<RowGroupRecordBatchReader>(
      ::arrow::MakeFlattenIterator(std::move(batches)), std::move(batch_schema));
}

/// Given a file reader and a list of row groups, this is a generator of record
/// batch generators (where each sub-generator is the contents of a single row group).
class RowGroupGenerator {
 public:
  using RecordBatchGenerator =
      ::arrow::AsyncGenerator<std::shared_ptr<::arrow::RecordBatch>>;

  struct ReadRequest {
    ::arrow::Future<RecordBatchGenerator> read;
    int64_t num_rows;
  };

  explicit RowGroupGenerator(std::shared_ptr<FileReaderImpl> arrow_reader,
                             ::arrow::internal::Executor* cpu_executor,
                             std::vector<int> row_groups, std::vector<int> column_indices,
                             int64_t min_rows_in_flight,
                             std::vector<int64_t> evict_before_offsets)
      : arrow_reader_(std::move(arrow_reader)),
        cpu_executor_(cpu_executor),
        row_groups_(std::move(row_groups)),
        column_indices_(std::move(column_indices)),
        min_rows_in_flight_(min_rows_in_flight),
        evict_before_offsets_(std::move(evict_before_offsets)),
        rows_in_flight_(0),
        index_(0),
        readahead_index_(0) {
    DCHECK(evict_before_offsets_.empty() ||
           evict_before_offsets_.size() == row_groups_.size() + 1);
  }

  ::arrow::Future<RecordBatchGenerator> operator()() {
    if (index_ >= row_groups_.size()) {
      return ::arrow::AsyncGeneratorEnd<RecordBatchGenerator>();
    }
    const size_t request_index = index_++;
    FillReadahead();
    DCHECK(!in_flight_reads_.empty());
    ReadRequest next = std::move(in_flight_reads_.front());
    in_flight_reads_.pop();
    rows_in_flight_ -= next.num_rows;
    if (evict_before_offsets_.empty()) {
      return next.read;
    }
    auto reader = arrow_reader_;
    return next.read.Then([reader, offset = evict_before_offsets_[request_index + 1]](
                              RecordBatchGenerator generator) {
      reader->parquet_reader()->EvictPreBufferedDataBefore(offset);
      return generator;
    });
  }

 private:
  void FillReadahead() {
    if (min_rows_in_flight_ == 0) {
      // No readahead, fetch the batch when it is asked for
      FetchNext();
    } else {
      while (readahead_index_ < row_groups_.size() &&
             rows_in_flight_ < min_rows_in_flight_) {
        FetchNext();
      }
    }
  }

  void FetchNext() {
    int row_group = row_groups_[readahead_index_++];
    std::vector<int> column_indices = column_indices_;
    auto reader = arrow_reader_;
    int64_t num_rows =
        reader->parquet_reader()->metadata()->RowGroup(row_group)->num_rows();
    rows_in_flight_ += num_rows;
    ::arrow::Future<RecordBatchGenerator> row_group_read;
    if (!reader->properties().pre_buffer()) {
      row_group_read = SubmitRead(cpu_executor_, reader, row_group, column_indices);
    } else {
      auto ready = reader->parquet_reader()->WhenBuffered({row_group}, column_indices);
      if (cpu_executor_) ready = cpu_executor_->TransferAlways(ready);
      row_group_read =
          ready.Then([cpu_executor = cpu_executor_, reader, row_group,
                      column_indices = std::move(
                          column_indices)]() -> ::arrow::Future<RecordBatchGenerator> {
            return ReadOneRowGroup(cpu_executor, reader, row_group, column_indices);
          });
    }
    in_flight_reads_.push({std::move(row_group_read), num_rows});
  }

  // Synchronous fallback for when pre-buffer isn't enabled.
  //
  // Making the Parquet reader truly asynchronous requires heavy refactoring, so the
  // generator piggybacks on ReadRangeCache. The lazy ReadRangeCache can be used for
  // async I/O without forcing readahead.
  static ::arrow::Future<RecordBatchGenerator> SubmitRead(
      ::arrow::internal::Executor* cpu_executor, std::shared_ptr<FileReaderImpl> self,
      const int row_group, const std::vector<int>& column_indices) {
    if (!cpu_executor) {
      return ReadOneRowGroup(cpu_executor, self, row_group, column_indices);
    }
    // If we have an executor, then force transfer (even if I/O was complete)
    return ::arrow::DeferNotOk(cpu_executor->Submit(ReadOneRowGroup, cpu_executor, self,
                                                    row_group, column_indices));
  }

  static ::arrow::Future<RecordBatchGenerator> ReadOneRowGroup(
      ::arrow::internal::Executor* cpu_executor, std::shared_ptr<FileReaderImpl> self,
      const int row_group, const std::vector<int>& column_indices) {
    // Skips bound checks/pre-buffering, since we've done that already
    const int64_t batch_size = self->properties().batch_size();
    return self->DecodeRowGroups(self, {row_group}, column_indices, cpu_executor)
        .Then([batch_size](const std::shared_ptr<Table>& table)
                  -> ::arrow::Result<RecordBatchGenerator> {
          ::arrow::TableBatchReader table_reader(*table);
          table_reader.set_chunksize(batch_size);
          ARROW_ASSIGN_OR_RAISE(auto batches, table_reader.ToRecordBatches());
          return ::arrow::MakeVectorGenerator(std::move(batches));
        });
  }

  std::shared_ptr<FileReaderImpl> arrow_reader_;
  ::arrow::internal::Executor* cpu_executor_;
  std::vector<int> row_groups_;
  std::vector<int> column_indices_;
  int64_t min_rows_in_flight_;
  std::vector<int64_t> evict_before_offsets_;
  std::queue<ReadRequest> in_flight_reads_;
  int64_t rows_in_flight_;
  size_t index_;
  size_t readahead_index_;
};

::arrow::Result<::arrow::AsyncGenerator<std::shared_ptr<::arrow::RecordBatch>>>
FileReaderImpl::GetRecordBatchGenerator(std::shared_ptr<FileReader> reader,
                                        const std::vector<int> row_group_indices,
                                        const std::vector<int> column_indices,
                                        ::arrow::internal::Executor* cpu_executor,
                                        int64_t rows_to_readahead) {
  RETURN_NOT_OK(BoundsCheck(row_group_indices, column_indices));
  if (rows_to_readahead < 0) {
    return Status::Invalid("rows_to_readahead must be >= 0");
  }
  if (reader_properties_.pre_buffer()) {
    BEGIN_PARQUET_CATCH_EXCEPTIONS
    reader_->PreBuffer(row_group_indices, column_indices, reader_properties_.io_context(),
                       reader_properties_.cache_options());
    END_PARQUET_CATCH_EXCEPTIONS
  }
  std::vector<int64_t> evict_before_offsets;
  if (reader_properties_.pre_buffer() && reader_properties_.auto_evict_read_cache() &&
      !column_indices.empty() && !row_group_indices.empty()) {
    const int64_t kNoMoreRanges = std::numeric_limits<int64_t>::max();
    evict_before_offsets.resize(row_group_indices.size() + 1, kNoMoreRanges);
    for (int64_t i = static_cast<int64_t>(row_group_indices.size()) - 1; i >= 0; --i) {
      ARROW_ASSIGN_OR_RAISE(
          auto ranges, reader_->GetReadRanges({row_group_indices[static_cast<size_t>(i)]},
                                              column_indices));
      int64_t rg_min = kNoMoreRanges;
      for (const auto& range : ranges) {
        rg_min = std::min(rg_min, range.offset);
      }
      evict_before_offsets[static_cast<size_t>(i)] =
          std::min(evict_before_offsets[static_cast<size_t>(i + 1)], rg_min);
    }
  }
  ::arrow::AsyncGenerator<RowGroupGenerator::RecordBatchGenerator> row_group_generator =
      RowGroupGenerator(::arrow::internal::checked_pointer_cast<FileReaderImpl>(reader),
                        cpu_executor, row_group_indices, column_indices,
                        rows_to_readahead, std::move(evict_before_offsets));
  ::arrow::AsyncGenerator<std::shared_ptr<::arrow::RecordBatch>> concatenated =
      ::arrow::MakeConcatenatedGenerator(std::move(row_group_generator));
  WRAP_ASYNC_GENERATOR(std::move(concatenated));
  return concatenated;
}

Status FileReaderImpl::GetColumn(int i, FileColumnIteratorFactory iterator_factory,
                                 std::unique_ptr<ColumnReader>* out) {
  RETURN_NOT_OK(BoundsCheckColumn(i));
  auto ctx = std::make_shared<ReaderContext>();
  ctx->reader = reader_.get();
  ctx->pool = pool_;
  ctx->iterator_factory = iterator_factory;
  ctx->filter_leaves = false;
  ctx->reader_properties = &reader_properties_;
  std::unique_ptr<ColumnReaderImpl> result;
  RETURN_NOT_OK(GetReader(manifest_.schema_fields[i], ctx, &result));
  *out = std::move(result);
  return Status::OK();
}

Result<std::shared_ptr<Table>> FileReaderImpl::ReadRowGroups(
    const std::vector<int>& row_groups, const std::vector<int>& column_indices) {
  RETURN_NOT_OK(BoundsCheck(row_groups, column_indices));

  // PARQUET-1698/PARQUET-1820: pre-buffer row groups/column chunks if enabled
  if (reader_properties_.pre_buffer()) {
    BEGIN_PARQUET_CATCH_EXCEPTIONS
    parquet_reader()->PreBuffer(row_groups, column_indices,
                                reader_properties_.io_context(),
                                reader_properties_.cache_options());
    END_PARQUET_CATCH_EXCEPTIONS
  }

  auto fut = DecodeRowGroups(/*self=*/nullptr, row_groups, column_indices,
                             /*cpu_executor=*/nullptr);
  return fut.MoveResult();
}

Future<std::shared_ptr<Table>> FileReaderImpl::DecodeRowGroups(
    std::shared_ptr<FileReaderImpl> self, const std::vector<int>& row_groups,
    const std::vector<int>& column_indices, ::arrow::internal::Executor* cpu_executor) {
  // `self` is used solely to keep `this` alive in an async context - but we use this
  // in a sync context too so use `this` over `self`
  std::vector<std::shared_ptr<ColumnReaderImpl>> readers;
  std::shared_ptr<::arrow::Schema> result_schema;
  std::vector<int> field_indices;
  RETURN_NOT_OK(GetFieldReaders(column_indices, row_groups, &readers, &result_schema,
                                &field_indices));
  // OptionalParallelForAsync requires an executor
  if (!cpu_executor) cpu_executor = ::arrow::internal::GetCpuThreadPool();

  auto read_column = [field_indices, row_groups, self, this](
                         size_t reader_index, std::shared_ptr<ColumnReaderImpl> reader)
      -> ::arrow::Result<std::shared_ptr<::arrow::ChunkedArray>> {
    std::shared_ptr<::arrow::ChunkedArray> column;
    RETURN_NOT_OK(
        ReadColumn(field_indices[reader_index], row_groups, reader.get(), &column));
    return column;
  };
  auto make_table = [result_schema, row_groups, self,
                     this](const ::arrow::ChunkedArrayVector& columns)
      -> ::arrow::Result<std::shared_ptr<Table>> {
    int64_t num_rows = 0;
    if (!columns.empty()) {
      num_rows = columns[0]->length();
    } else {
      for (int i : row_groups) {
        num_rows += parquet_reader()->metadata()->RowGroup(i)->num_rows();
      }
    }
    auto table = Table::Make(std::move(result_schema), columns, num_rows);
    RETURN_NOT_OK(table->Validate());
    return table;
  };
  return ::arrow::internal::OptionalParallelForAsync(reader_properties_.use_threads(),
                                                     std::move(readers), read_column,
                                                     cpu_executor)
      .Then(std::move(make_table));
}

std::shared_ptr<RowGroupReader> FileReaderImpl::RowGroup(int row_group_index) {
  return std::make_shared<RowGroupReaderImpl>(this, row_group_index);
}

// ----------------------------------------------------------------------
// Public factory functions

Status FileReader::ReadTable(std::shared_ptr<Table>* out) {
  ARROW_ASSIGN_OR_RAISE(*out, ReadTable());
  return Status::OK();
}

Status FileReader::ReadTable(const std::vector<int>& column_indices,
                             std::shared_ptr<Table>* out) {
  ARROW_ASSIGN_OR_RAISE(*out, ReadTable(column_indices));
  return Status::OK();
}

Status FileReader::ReadRowGroup(int i, const std::vector<int>& column_indices,
                                std::shared_ptr<Table>* out) {
  ARROW_ASSIGN_OR_RAISE(*out, ReadRowGroup(i, column_indices));
  return Status::OK();
}

Status FileReader::ReadRowGroup(int i, std::shared_ptr<Table>* out) {
  ARROW_ASSIGN_OR_RAISE(*out, ReadRowGroup(i));
  return Status::OK();
}

Status FileReader::ReadRowGroups(const std::vector<int>& row_groups,
                                 const std::vector<int>& column_indices,
                                 std::shared_ptr<Table>* out) {
  ARROW_ASSIGN_OR_RAISE(*out, ReadRowGroups(row_groups, column_indices));
  return Status::OK();
}

Status FileReader::ReadRowGroups(const std::vector<int>& row_groups,
                                 std::shared_ptr<Table>* out) {
  ARROW_ASSIGN_OR_RAISE(*out, ReadRowGroups(row_groups));
  return Status::OK();
}

Result<std::unique_ptr<FileReader>> FileReader::Make(
    ::arrow::MemoryPool* pool, std::unique_ptr<ParquetFileReader> parquet_reader,
    const ArrowReaderProperties& properties) {
  std::unique_ptr<FileReader> reader =
      std::make_unique<FileReaderImpl>(pool, std::move(parquet_reader), properties);
  RETURN_NOT_OK(static_cast<FileReaderImpl*>(reader.get())->Init());
  return reader;
}

Result<std::unique_ptr<FileReader>> FileReader::Make(
    ::arrow::MemoryPool* pool, std::unique_ptr<ParquetFileReader> parquet_reader) {
  return Make(pool, std::move(parquet_reader), default_arrow_reader_properties());
}

FileReaderBuilder::FileReaderBuilder()
    : pool_(::arrow::default_memory_pool()),
      properties_(default_arrow_reader_properties()) {}

Status FileReaderBuilder::Open(std::shared_ptr<::arrow::io::RandomAccessFile> file,
                               const ReaderProperties& properties,
                               std::shared_ptr<FileMetaData> metadata) {
  PARQUET_CATCH_NOT_OK(raw_reader_ = ParquetReader::Open(std::move(file), properties,
                                                         std::move(metadata)));
  return Status::OK();
}

Status FileReaderBuilder::OpenFile(const std::string& path, bool memory_map,
                                   const ReaderProperties& properties,
                                   std::shared_ptr<FileMetaData> metadata) {
  PARQUET_CATCH_NOT_OK(raw_reader_ = ParquetReader::OpenFile(path, memory_map, properties,
                                                             std::move(metadata)));
  return Status::OK();
}

FileReaderBuilder* FileReaderBuilder::memory_pool(::arrow::MemoryPool* pool) {
  pool_ = pool;
  return this;
}

FileReaderBuilder* FileReaderBuilder::properties(
    const ArrowReaderProperties& arg_properties) {
  properties_ = arg_properties;
  return this;
}

Status FileReaderBuilder::Build(std::unique_ptr<FileReader>* out) {
  ARROW_ASSIGN_OR_RAISE(*out,
                        FileReader::Make(pool_, std::move(raw_reader_), properties_));
  return Status::OK();
}

Result<std::unique_ptr<FileReader>> FileReaderBuilder::Build() {
  return FileReader::Make(pool_, std::move(raw_reader_), properties_);
}

Result<std::unique_ptr<FileReader>> OpenFile(
    std::shared_ptr<::arrow::io::RandomAccessFile> file, MemoryPool* pool) {
  FileReaderBuilder builder;
  RETURN_NOT_OK(builder.Open(std::move(file)));
  return builder.memory_pool(pool)->Build();
}

}  // namespace parquet::arrow
