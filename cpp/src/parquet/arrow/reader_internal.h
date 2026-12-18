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

#pragma once

#include <algorithm>
#include <cstdint>
#include <functional>
#include <memory>
#include <unordered_set>
#include <utility>
#include <vector>

#include "parquet/arrow/schema.h"
#include "parquet/column_reader.h"
#include "parquet/file_reader.h"
#include "parquet/metadata.h"
#include "parquet/platform.h"
#include "parquet/row_selection_internal.h"
#include "parquet/schema.h"

namespace arrow {

class Array;
class ChunkedArray;
class DataType;
class Field;
class KeyValueMetadata;
class Schema;

}  // namespace arrow

using arrow::Status;

namespace parquet {

class ArrowReaderProperties;

namespace arrow {

class ColumnReaderImpl;

using ::parquet::internal::RowGroupSelection;

// The group-local selections bound page I/O. Decoders consume the original
// runs, which can span multiple groups or extend beyond the last one.
struct RowGroupSelections {
  std::vector<RowGroupSelection> groups;
  std::vector<RowSelector> runs;
  int64_t num_rows = 0;        // All rows in scan order, including pruned groups.
  int64_t requested_rows = 0;  // Sum of select runs before any reads.
  bool exact_reads = false;
};

// ----------------------------------------------------------------------
// Iteration utilities

// Abstraction to decouple row group iteration details from the ColumnReader,
// so we can read only a single row group if we want
class FileColumnIterator {
 public:
  explicit FileColumnIterator(
      int column_index, ParquetFileReader* reader,
      std::shared_ptr<const std::vector<int>> row_groups,
      std::shared_ptr<const RowGroupSelections> selections = nullptr)
      : column_index_(column_index),
        reader_(reader),
        schema_(reader->metadata()->schema()),
        row_groups_(std::move(row_groups)),
        row_group_index_(-1),
        selections_(std::move(selections)) {}

  virtual ~FileColumnIterator() {}

  std::unique_ptr<::parquet::PageReader> NextChunk() {
    if (next_row_group_ == row_groups_->size()) {
      return nullptr;
    }

    const auto index = next_row_group_++;
    row_group_index_ = (*row_groups_)[index];
    if (selections_) {
      const auto& group = selections_->groups[index];
      if (group.reader) return group.reader->GetColumnPageReader(column_index_);
    }
    return reader_->RowGroup(row_group_index_)->GetColumnPageReader(column_index_);
  }

  const RowGroupSelections* selections() const { return selections_.get(); }

  int64_t next_group_start() const {
    return next_row_group_ < selections_->groups.size()
               ? selections_->groups[next_row_group_].first_row
               : selections_->num_rows;
  }

  const SchemaDescriptor* schema() const { return schema_; }

  const ColumnDescriptor* descr() const { return schema_->Column(column_index_); }

  std::shared_ptr<FileMetaData> metadata() const { return reader_->metadata(); }

  std::unique_ptr<RowGroupMetaData> row_group_metadata() const {
    return metadata()->RowGroup(row_group_index_);
  }

  std::unique_ptr<ColumnChunkMetaData> column_chunk_metadata() const {
    return row_group_metadata()->ColumnChunk(column_index_);
  }

  int column_index() const { return column_index_; }

  int row_group_index() const { return row_group_index_; }

 protected:
  int column_index_;
  ParquetFileReader* reader_;
  const SchemaDescriptor* schema_;
  std::shared_ptr<const std::vector<int>> row_groups_;
  size_t next_row_group_ = 0;
  int row_group_index_;
  std::shared_ptr<const RowGroupSelections> selections_;
};

using FileColumnIteratorFactory =
    std::function<FileColumnIterator*(int, ParquetFileReader*)>;

struct ReaderContext {
  ParquetFileReader* reader;
  ::arrow::MemoryPool* pool;
  FileColumnIteratorFactory iterator_factory;
  bool filter_leaves;
  std::shared_ptr<std::unordered_set<int>> included_leaves;
  ArrowReaderProperties* reader_properties;

  bool IncludesLeaf(int leaf_index) const {
    if (this->filter_leaves) {
      return this->included_leaves->find(leaf_index) != this->included_leaves->end();
    }
    return true;
  }
};

Status TransferColumnData(::parquet::internal::RecordReader* reader,
                          std::unique_ptr<::parquet::ColumnChunkMetaData> metadata,
                          const std::shared_ptr<::arrow::Field>& value_field,
                          const ColumnDescriptor* descr, const ReaderContext* ctx,
                          std::shared_ptr<::arrow::ChunkedArray>* out);

}  // namespace arrow
}  // namespace parquet
