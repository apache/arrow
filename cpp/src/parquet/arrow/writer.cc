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

#include "parquet/arrow/writer.h"

#include <algorithm>
#include <cmath>
#include <deque>
#include <memory>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "arrow/array.h"
#include "arrow/array/concatenate.h"
#include "arrow/extension_type.h"
#include "arrow/ipc/writer.h"
#include "arrow/record_batch.h"
#include "arrow/table.h"
#include "arrow/type.h"
#include "arrow/util/base64.h"
#include "arrow/util/bit_run_reader.h"
#include "arrow/util/checked_cast.h"
#include "arrow/util/float16.h"
#include "arrow/util/key_value_metadata.h"
#include "arrow/util/logging_internal.h"
#include "arrow/util/parallel.h"
#include "arrow/util/task_group.h"

#include "parquet/arrow/path_internal.h"
#include "parquet/arrow/reader_internal.h"
#include "parquet/arrow/schema.h"
#include "parquet/column_writer.h"
#include "parquet/exception.h"
#include "parquet/file_writer.h"
#include "parquet/platform.h"
#include "parquet/schema.h"

using arrow::Array;
using arrow::ArrayData;
using arrow::BinaryArray;
using arrow::BooleanArray;
using arrow::ChunkedArray;
using arrow::DataType;
using arrow::DictionaryArray;
using arrow::ExtensionArray;
using arrow::ExtensionType;
using arrow::Field;
using arrow::FieldVector;
using arrow::FixedSizeBinaryArray;
using arrow::ListArray;
using arrow::MemoryPool;
using arrow::NumericArray;
using arrow::PrimitiveArray;
using arrow::RecordBatch;
using arrow::ResizableBuffer;
using arrow::Result;
using arrow::Status;
using arrow::Table;
using arrow::TimeUnit;

using arrow::internal::checked_cast;

using parquet::ParquetFileWriter;
using parquet::ParquetVersion;
using parquet::schema::GroupNode;

namespace parquet::arrow {

namespace {

int CalculateLeafCount(const DataType* type) {
  while (type->id() == ::arrow::Type::EXTENSION) {
    type = checked_cast<const ExtensionType&>(*type).storage_type().get();
  }
  // Note num_fields() can be 0 for an empty struct type
  if (!::arrow::is_nested(type->id())) {
    // Primitive type.
    return 1;
  }

  int num_leaves = 0;
  for (const auto& field : type->fields()) {
    num_leaves += CalculateLeafCount(field->type().get());
  }
  return num_leaves;
}

// Returns the root ancestor of |schema_field|.
const SchemaField* GetRootField(const SchemaManifest& schema_manifest,
                                const SchemaField* schema_field) {
  DCHECK(schema_field != nullptr);
  while (const SchemaField* parent = schema_manifest.GetParent(schema_field)) {
    schema_field = parent;
  }
  return schema_field;
}

// Determines if the |schema_field|'s root ancestor is nullable.
bool HasNullableRoot(const SchemaManifest& schema_manifest,
                     const SchemaField* schema_field) {
  return GetRootField(schema_manifest, schema_field)->field->nullable();
}

// Returns true if |descr| is the element column of a FINITE_VECTOR-annotated group.
bool IsFiniteVectorElement(const ColumnDescriptor& descr) {
  const schema::Node* list = descr.schema_node()->parent();
  return list != nullptr && list->parent() != nullptr &&
         list->parent()->logical_type()->is_finite_vector();
}

// Returns true if |schema_field| corresponds to a FINITE_VECTOR-annotated group.
bool IsFiniteVectorField(const SchemaManifest& schema_manifest,
                         const SchemaField& schema_field) {
  return schema_field.children.size() == 1 &&
         schema_field.children[0].column_index != -1 &&
         IsFiniteVectorElement(
             *schema_manifest.descr->Column(schema_field.children[0].column_index));
}

// Returns true if |schema_field| or one of its descendants is a FINITE_VECTOR-annotated
// group.
bool HasFiniteVector(const SchemaManifest& schema_manifest,
                     const SchemaField& schema_field) {
  return IsFiniteVectorField(schema_manifest, schema_field) ||
         std::any_of(schema_field.children.begin(), schema_field.children.end(),
                     [&](const SchemaField& child) {
                       return HasFiniteVector(schema_manifest, child);
                     });
}

// Returns a nested type of the same kind as |type| with the given child |fields|.
Result<std::shared_ptr<DataType>> WithChildFields(const DataType& type,
                                                  FieldVector fields) {
  switch (type.id()) {
    case ::arrow::Type::STRUCT:
      return ::arrow::struct_(std::move(fields));
    case ::arrow::Type::LIST:
      return ::arrow::list(std::move(fields[0]));
    case ::arrow::Type::LARGE_LIST:
      return ::arrow::large_list(std::move(fields[0]));
    case ::arrow::Type::LIST_VIEW:
      return ::arrow::list_view(std::move(fields[0]));
    case ::arrow::Type::LARGE_LIST_VIEW:
      return ::arrow::large_list_view(std::move(fields[0]));
    case ::arrow::Type::FIXED_SIZE_LIST:
      return ::arrow::fixed_size_list(
          std::move(fields[0]),
          checked_cast<const ::arrow::FixedSizeListType&>(type).list_size());
    case ::arrow::Type::MAP:
      return std::make_shared<::arrow::MapType>(
          std::move(fields[0]),
          checked_cast<const ::arrow::MapType&>(type).keys_sorted());
    default:
      return Status::NotImplemented("Cannot rebuild nested type ", type.ToString());
  }
}

// The element of a FINITE_VECTOR-annotated group is a required Parquet field, but the
// corresponding Arrow FixedSizeList element field may be nullable. Mark such
// element fields non-nullable so that the computed definition levels match the
// Parquet schema. The absence of nulls and non-finite values is checked by
// CheckFiniteVectorElements.
Result<std::shared_ptr<ArrayData>> MakeFiniteVectorElementsRequired(
    const std::shared_ptr<ArrayData>& data, const SchemaManifest& schema_manifest,
    const SchemaField& schema_field) {
  if (!HasFiniteVector(schema_manifest, schema_field)) {
    return data;
  }
  std::shared_ptr<DataType> type = data->type;
  // Extension types may be nested; schema conversion unwraps them all.
  while (type->id() == ::arrow::Type::EXTENSION) {
    type = checked_cast<const ExtensionType&>(*type).storage_type();
  }
  if (IsFiniteVectorField(schema_manifest, schema_field)) {
    const int32_t expected_size =
        checked_cast<const ::arrow::FixedSizeListType&>(*schema_field.field->type())
            .list_size();
    if (type->id() != ::arrow::Type::FIXED_SIZE_LIST) {
      return Status::Invalid("FINITE_VECTOR field '", schema_field.field->name(),
                             "' expects FixedSizeList of size ", expected_size, ", got ",
                             type->ToString());
    }
    const int32_t actual_size =
        checked_cast<const ::arrow::FixedSizeListType&>(*type).list_size();
    if (actual_size != expected_size) {
      return Status::Invalid("FINITE_VECTOR field '", schema_field.field->name(),
                             "' expects list size ", expected_size, ", got ",
                             actual_size);
    }
    if (!type->field(0)->nullable()) {
      return data;
    }
    // Extension types are dropped; only the storage is needed for writing.
    auto out = data->Copy();
    out->type =
        ::arrow::fixed_size_list(type->field(0)->WithNullable(false), expected_size);
    return out;
  }

  const int num_fields = type->num_fields();
  if (!::arrow::is_nested(type->id()) ||
      static_cast<size_t>(num_fields) != schema_field.children.size() ||
      static_cast<size_t>(num_fields) != data->child_data.size()) {
    return Status::Invalid("FINITE_VECTOR ancestor field '", schema_field.field->name(),
                           "' has incompatible type ", type->ToString());
  }

  bool modified = false;
  std::vector<std::shared_ptr<ArrayData>> children(num_fields);
  for (int i = 0; i < num_fields; ++i) {
    ARROW_ASSIGN_OR_RAISE(
        children[i], MakeFiniteVectorElementsRequired(
                         data->child_data[i], schema_manifest, schema_field.children[i]));
    modified |= children[i] != data->child_data[i];
  }
  if (!modified) {
    return data;
  }

  FieldVector fields = type->fields();
  for (int i = 0; i < num_fields; ++i) {
    fields[i] = fields[i]->WithType(children[i]->type);
  }
  // Extension types are dropped; only the storage is needed for writing.
  auto out = data->Copy();
  ARROW_ASSIGN_OR_RAISE(out->type, WithChildFields(*type, std::move(fields)));
  out->child_data = std::move(children);
  return out;
}

// Checks that the values written for the element of a FINITE_VECTOR-annotated group
// are non-null and finite. Extension layers must already be unwrapped.
Status CheckFiniteVectorElements(const Array& values, const ColumnDescriptor& descr) {
  DCHECK_NE(values.type_id(), ::arrow::Type::EXTENSION);
  if (values.type_id() == ::arrow::Type::DICTIONARY) {
    // Excluded when the schema is derived (see IsFiniteVectorEligibleValueType); the
    // value checks below need decoded values.
    return Status::Invalid("FINITE_VECTOR column '", descr.path()->ToDotString(),
                           "' cannot be written from dictionary-encoded values");
  }
  if (values.null_count() != 0) {
    return Status::Invalid("FINITE_VECTOR column '", descr.path()->ToDotString(),
                           "' contains a null element");
  }
  // Defense-in-depth for callers that bypass schema matching (e.g. FileWriter::Make).
  auto check_finite = [&](::arrow::Type::type expected_id, auto array_tag,
                          auto is_finite_fn) -> Status {
    using ArrayType = std::remove_pointer_t<decltype(array_tag)>;
    if (values.type_id() != expected_id) {
      return Status::Invalid("FINITE_VECTOR column '", descr.path()->ToDotString(),
                             "' has incompatible element type ",
                             values.type()->ToString());
    }
    if (values.length() > 0) {
      const auto& array = checked_cast<const ArrayType&>(values);
      const auto* raw = array.raw_values();
      const int64_t length = array.length();
      constexpr int64_t kBlockSize = 1024;
      for (int64_t i = 0; i < length; i += kBlockSize) {
        const int64_t end = std::min(i + kBlockSize, length);
        bool all_finite = true;
        for (int64_t j = i; j < end; ++j) {
          all_finite &= is_finite_fn(raw[j]);
        }
        if (!all_finite) {
          return Status::Invalid("FINITE_VECTOR column '", descr.path()->ToDotString(),
                                 "' contains a non-finite element");
        }
      }
    }
    return Status::OK();
  };
  if (descr.logical_type()->is_float16()) {
    return check_finite(
        ::arrow::Type::HALF_FLOAT, static_cast<const ::arrow::HalfFloatArray*>(nullptr),
        [](uint16_t v) { return ::arrow::util::Float16::FromBits(v).is_finite(); });
  } else if (descr.physical_type() == Type::FLOAT) {
    return check_finite(::arrow::Type::FLOAT,
                        static_cast<const ::arrow::FloatArray*>(nullptr),
                        [](float v) { return std::isfinite(v); });
  } else if (descr.physical_type() == Type::DOUBLE) {
    return check_finite(::arrow::Type::DOUBLE,
                        static_cast<const ::arrow::DoubleArray*>(nullptr),
                        [](double v) { return std::isfinite(v); });
  }
  return Status::OK();
}

// Validates all reachable FINITE_VECTOR elements in |array| directly without
// allocating or computing Parquet definition/repetition levels. Callers must
// ensure |schema_field| contains a FINITE_VECTOR descendant.
Status ValidateFiniteVectorArray(const Array& array,
                                 const SchemaManifest& schema_manifest,
                                 const SchemaField& schema_field) {
  DCHECK(HasFiniteVector(schema_manifest, schema_field));
  const Array* current = &array;
  while (current->type_id() == ::arrow::Type::EXTENSION) {
    current = checked_cast<const ExtensionArray&>(*current).storage().get();
  }
  auto visit_valid_runs = [&](auto&& on_run) -> Status {
    // Match PathBuilder::MaybeAddNullable(), which ignores null bitmaps on
    // non-nullable fields and still writes every slot.
    const uint8_t* bitmap =
        (!schema_field.field->nullable() || current->null_count() == 0)
            ? nullptr
            : current->null_bitmap_data();
    return ::arrow::internal::VisitSetBitRuns(bitmap, current->offset(),
                                              current->length(), on_run);
  };
  if (IsFiniteVectorField(schema_manifest, schema_field)) {
    const int32_t expected_size =
        checked_cast<const ::arrow::FixedSizeListType&>(*schema_field.field->type())
            .list_size();
    if (current->type_id() != ::arrow::Type::FIXED_SIZE_LIST) {
      return Status::Invalid("FINITE_VECTOR field '", schema_field.field->name(),
                             "' expects FixedSizeList of size ", expected_size, ", got ",
                             current->type()->ToString());
    }
    const auto& fsl = checked_cast<const ::arrow::FixedSizeListArray&>(*current);
    if (fsl.value_length() != expected_size) {
      return Status::Invalid("FINITE_VECTOR field '", schema_field.field->name(),
                             "' expects list size ", expected_size, ", got ",
                             fsl.value_length());
    }
    if (current->length() == 0) {
      return Status::OK();
    }
    const Array* values = fsl.values().get();
    while (values->type_id() == ::arrow::Type::EXTENSION) {
      values = checked_cast<const ExtensionArray&>(*values).storage().get();
    }
    const ColumnDescriptor& descr =
        *schema_manifest.descr->Column(schema_field.children[0].column_index);
    const bool needs_finite_check = descr.logical_type()->is_float16() ||
                                    descr.physical_type() == Type::FLOAT ||
                                    descr.physical_type() == Type::DOUBLE;
    if (!needs_finite_check && values->type_id() != ::arrow::Type::DICTIONARY &&
        values->null_count() == 0) {
      return Status::OK();
    }
    return visit_valid_runs([&](int64_t pos, int64_t len) -> Status {
      return CheckFiniteVectorElements(
          *values->Slice(fsl.value_offset(pos), len * expected_size), descr);
    });
  }

  const int num_fields = current->type()->num_fields();
  if (!::arrow::is_nested(current->type_id()) ||
      static_cast<size_t>(num_fields) != schema_field.children.size() ||
      static_cast<size_t>(num_fields) != current->data()->child_data.size()) {
    return Status::Invalid("FINITE_VECTOR ancestor field '", schema_field.field->name(),
                           "' has incompatible type ", current->type()->ToString());
  }
  if (current->length() == 0) {
    return Status::OK();
  }
  auto validate_list = [&](const auto& list_arr) -> Status {
    return visit_valid_runs([&](int64_t pos, int64_t len) -> Status {
      const int64_t start = list_arr.value_offset(pos);
      const int64_t end = list_arr.value_offset(pos + len);
      if (end > start) {
        return ValidateFiniteVectorArray(*list_arr.values()->Slice(start, end - start),
                                         schema_manifest, schema_field.children[0]);
      }
      return Status::OK();
    });
  };
  auto validate_list_view = [&](const auto& list_view) -> Status {
    return visit_valid_runs([&](int64_t pos, int64_t len) -> Status {
      int64_t run_start = 0;
      int64_t run_end = 0;
      auto flush = [&]() -> Status {
        if (run_end > run_start) {
          RETURN_NOT_OK(ValidateFiniteVectorArray(
              *list_view.values()->Slice(run_start, run_end - run_start), schema_manifest,
              schema_field.children[0]));
        }
        return Status::OK();
      };
      for (int64_t i = pos; i < pos + len; ++i) {
        const int64_t item_len = list_view.value_length(i);
        if (item_len == 0) {
          continue;
        }
        const int64_t item_start = list_view.value_offset(i);
        if (item_start == run_end && run_end > run_start) {
          run_end += item_len;
        } else {
          RETURN_NOT_OK(flush());
          run_start = item_start;
          run_end = item_start + item_len;
        }
      }
      return flush();
    });
  };
  switch (current->type_id()) {
    case ::arrow::Type::STRUCT: {
      const auto& struct_arr = checked_cast<const ::arrow::StructArray&>(*current);
      for (int i = 0; i < num_fields; ++i) {
        if (!HasFiniteVector(schema_manifest, schema_field.children[i])) {
          continue;
        }
        std::shared_ptr<Array> child = struct_arr.field(i);
        RETURN_NOT_OK(visit_valid_runs([&](int64_t pos, int64_t len) -> Status {
          return ValidateFiniteVectorArray(*child->Slice(pos, len), schema_manifest,
                                           schema_field.children[i]);
        }));
      }
      return Status::OK();
    }
    case ::arrow::Type::LIST:
      return validate_list(checked_cast<const ::arrow::ListArray&>(*current));
    case ::arrow::Type::MAP:
      return validate_list(checked_cast<const ::arrow::MapArray&>(*current));
    case ::arrow::Type::LARGE_LIST:
      return validate_list(checked_cast<const ::arrow::LargeListArray&>(*current));
    case ::arrow::Type::LIST_VIEW:
      return validate_list_view(checked_cast<const ::arrow::ListViewArray&>(*current));
    case ::arrow::Type::LARGE_LIST_VIEW:
      return validate_list_view(
          checked_cast<const ::arrow::LargeListViewArray&>(*current));
    case ::arrow::Type::FIXED_SIZE_LIST: {
      const auto& fsl = checked_cast<const ::arrow::FixedSizeListArray&>(*current);
      const int32_t list_size = fsl.value_length();
      if (list_size == 0) {
        return Status::OK();
      }
      return visit_valid_runs([&](int64_t pos, int64_t len) -> Status {
        return ValidateFiniteVectorArray(
            *fsl.values()->Slice(fsl.value_offset(pos), len * list_size), schema_manifest,
            schema_field.children[0]);
      });
    }
    default:
      return Status::NotImplemented("FINITE_VECTOR validation not supported for ",
                                    current->type()->ToString());
  }
}

Status GetSchemaMetadata(const ::arrow::Schema& schema, ::arrow::MemoryPool* pool,
                         const ArrowWriterProperties& properties,
                         std::shared_ptr<const KeyValueMetadata>* out) {
  if (!properties.store_schema()) {
    *out = nullptr;
    return Status::OK();
  }

  static const std::string kArrowSchemaKey = "ARROW:schema";
  std::shared_ptr<KeyValueMetadata> result;
  if (schema.metadata()) {
    result = schema.metadata()->Copy();
  } else {
    result = ::arrow::key_value_metadata({}, {});
  }

  ARROW_ASSIGN_OR_RAISE(std::shared_ptr<Buffer> serialized,
                        ::arrow::ipc::SerializeSchema(schema, pool));

  // The serialized schema is not UTF-8, which is required for Thrift
  std::string schema_as_string = serialized->ToString();
  std::string schema_base64 = ::arrow::util::base64_encode(schema_as_string);
  result->Append(kArrowSchemaKey, std::move(schema_base64));
  *out = std::move(result);
  return Status::OK();
}

// Manages writing nested parquet columns with support for all nested types
// supported by parquet.
class ArrowColumnWriterV2 {
 public:
  // Constructs a new object (use Make() method below to construct from
  // A ChunkedArray).
  // level_builders should contain one MultipathLevelBuilder per chunk of the
  // Arrow-column to write.
  ArrowColumnWriterV2(std::vector<std::unique_ptr<MultipathLevelBuilder>> level_builders,
                      int start_leaf_column_index, int leaf_count,
                      RowGroupWriter* row_group_writer)
      : level_builders_(std::move(level_builders)),
        start_leaf_column_index_(start_leaf_column_index),
        leaf_count_(leaf_count),
        row_group_writer_(row_group_writer) {}

  // Writes out all leaf parquet columns to the RowGroupWriter that this
  // object was constructed with.  Each leaf column is written fully before
  // the next column is written (i.e. no buffering is assumed).
  //
  // Columns are written in DFS order.
  Status Write(ArrowWriteContext* ctx, bool check_finite_vector = true) {
    for (int leaf_idx = 0; leaf_idx < leaf_count_; leaf_idx++) {
      ColumnWriter* column_writer;
      if (row_group_writer_->buffered()) {
        const int column_index = start_leaf_column_index_ + leaf_idx;
        PARQUET_CATCH_NOT_OK(column_writer = row_group_writer_->column(column_index));
      } else {
        PARQUET_CATCH_NOT_OK(column_writer = row_group_writer_->NextColumn());
      }
      const bool is_vector_element =
          check_finite_vector && IsFiniteVectorElement(*column_writer->descr());
      for (auto& level_builder : level_builders_) {
        RETURN_NOT_OK(level_builder->Write(
            leaf_idx, ctx, [&](const MultipathLevelBuilderResult& result) {
              size_t visited_component_size = result.post_list_visited_elements.size();
              DCHECK_GT(visited_component_size, 0);
              std::shared_ptr<Array> values_array;
              if (visited_component_size == 1) {
                const ElementRange& range = result.post_list_visited_elements[0];
                values_array = result.leaf_array->Slice(range.start, range.Size());
              } else {
                // Multiple leaf ranges can be produced when child values are
                // skipped, such as null fixed-size-list slots, or when
                // list-view ranges are non-contiguous. Concatenate the slices
                // in logical write order.
                ::arrow::ArrayVector arrays;
                arrays.reserve(visited_component_size);
                for (const auto& range : result.post_list_visited_elements) {
                  DCHECK(!range.Empty());
                  arrays.push_back(result.leaf_array->Slice(range.start, range.Size()));
                }
                ARROW_ASSIGN_OR_RAISE(values_array,
                                      ::arrow::Concatenate(arrays, ctx->memory_pool));
              }
              if (is_vector_element) {
                RETURN_NOT_OK(
                    CheckFiniteVectorElements(*values_array, *column_writer->descr()));
              }

              return column_writer->WriteArrow(result.def_levels, result.rep_levels,
                                               result.def_rep_level_count, *values_array,
                                               ctx, result.leaf_is_nullable);
            }));
      }

      if (!row_group_writer_->buffered()) {
        PARQUET_CATCH_NOT_OK(column_writer->Close());
      }
    }
    return Status::OK();
  }

  // Make a new object by converting each chunk in |data| to a MultipathLevelBuilder.
  //
  // It is necessary to create a new builder per array because the MultipathlevelBuilder
  // extracts the data necessary for writing each leaf column at construction time.
  // (it optimizes based on null count) and with slicing via |offset| ephemeral
  // chunks are created which need to be tracked across each leaf column-write.
  // This decision could potentially be revisited if we wanted to use "buffered"
  // RowGroupWriters (we could construct each builder on demand in that case).
  static ::arrow::Result<std::unique_ptr<ArrowColumnWriterV2>> Make(
      const ChunkedArray& data, int64_t offset, const int64_t size,
      const SchemaManifest& schema_manifest, RowGroupWriter* row_group_writer,
      int start_leaf_column_index = -1, bool has_finite_vector = true) {
    int64_t absolute_position = 0;
    int chunk_index = 0;
    int64_t chunk_offset = 0;
    if (data.length() == 0) {
      return std::make_unique<ArrowColumnWriterV2>(
          std::vector<std::unique_ptr<MultipathLevelBuilder>>{}, start_leaf_column_index,
          CalculateLeafCount(data.type().get()), row_group_writer);
    }
    while (chunk_index < data.num_chunks() && absolute_position < offset) {
      const int64_t chunk_length = data.chunk(chunk_index)->length();
      if (absolute_position + chunk_length > offset) {
        // Relative offset into the chunk to reach the desired start offset for
        // writing
        chunk_offset = offset - absolute_position;
        break;
      } else {
        ++chunk_index;
        absolute_position += chunk_length;
      }
    }

    if (absolute_position >= data.length()) {
      return Status::Invalid("Cannot write data at offset past end of chunked array");
    }

    int64_t values_written = 0;
    std::vector<std::unique_ptr<MultipathLevelBuilder>> builders;
    const int leaf_count = CalculateLeafCount(data.type().get());
    bool is_nullable = false;
    // Set only if the column contains a FINITE_VECTOR-annotated group
    const SchemaField* vector_root_field = nullptr;

    int column_index = 0;
    if (row_group_writer->buffered()) {
      column_index = start_leaf_column_index;
    } else {
      // The row_group_writer hasn't been advanced yet so add 1 to the current
      // which is the one this instance will start writing for.
      column_index = row_group_writer->current_column() + 1;
    }

    for (int leaf_offset = 0; leaf_offset < leaf_count; ++leaf_offset) {
      const SchemaField* schema_field = nullptr;
      RETURN_NOT_OK(
          schema_manifest.GetColumnField(column_index + leaf_offset, &schema_field));
      bool nullable_root = HasNullableRoot(schema_manifest, schema_field);
      if (leaf_offset == 0) {
        is_nullable = nullable_root;
        if (has_finite_vector) {
          const SchemaField* root_field = GetRootField(schema_manifest, schema_field);
          if (HasFiniteVector(schema_manifest, *root_field)) {
            vector_root_field = root_field;
          }
        }
      }

// Don't validate common ancestry for all leafs if not in debug.
#ifndef NDEBUG
      break;
#else
      if (is_nullable != nullable_root) {
        return Status::UnknownError(
            "Unexpected mismatched nullability between column index",
            column_index + leaf_offset, " and ", column_index);
      }
#endif
    }
    while (values_written < size) {
      const Array& chunk = *data.chunk(chunk_index);
      const int64_t available_values = chunk.length() - chunk_offset;
      const int64_t chunk_write_size = std::min(size - values_written, available_values);

      // The chunk offset here will be 0 except for possibly the first chunk
      // because of the advancing logic above
      std::shared_ptr<Array> array_to_write = chunk.Slice(chunk_offset, chunk_write_size);
      if (vector_root_field != nullptr) {
        ARROW_ASSIGN_OR_RAISE(
            std::shared_ptr<ArrayData> prepared,
            MakeFiniteVectorElementsRequired(array_to_write->data(), schema_manifest,
                                             *vector_root_field));
        if (prepared != array_to_write->data()) {
          array_to_write = ::arrow::MakeArray(std::move(prepared));
        }
      }

      if (array_to_write->length() > 0) {
        ARROW_ASSIGN_OR_RAISE(std::unique_ptr<MultipathLevelBuilder> builder,
                              MultipathLevelBuilder::Make(*array_to_write, is_nullable));
        if (leaf_count != builder->GetLeafCount()) {
          return Status::UnknownError("data type leaf_count != builder_leaf_count",
                                      leaf_count, " ", builder->GetLeafCount());
        }
        builders.emplace_back(std::move(builder));
      }

      if (chunk_write_size == available_values) {
        chunk_offset = 0;
        ++chunk_index;
      }
      values_written += chunk_write_size;
    }
    return std::make_unique<ArrowColumnWriterV2>(std::move(builders), column_index,
                                                 leaf_count, row_group_writer);
  }

  int leaf_count() const { return leaf_count_; }

 private:
  // One builder per column-chunk.
  std::vector<std::unique_ptr<MultipathLevelBuilder>> level_builders_;
  int start_leaf_column_index_;
  int leaf_count_;
  RowGroupWriter* row_group_writer_;
};

}  // namespace

// ----------------------------------------------------------------------
// FileWriter implementation

class FileWriterImpl : public FileWriter {
 public:
  FileWriterImpl(std::shared_ptr<::arrow::Schema> schema, MemoryPool* pool,
                 std::unique_ptr<ParquetFileWriter> writer,
                 std::shared_ptr<ArrowWriterProperties> arrow_properties)
      : schema_(std::move(schema)),
        writer_(std::move(writer)),
        row_group_writer_(nullptr),
        column_write_context_(pool, arrow_properties.get()),
        arrow_properties_(std::move(arrow_properties)),
        closed_(false) {
    if (arrow_properties_->use_threads()) {
      parallel_column_write_contexts_.reserve(schema_->num_fields());
      for (int i = 0; i < schema_->num_fields(); ++i) {
        // Explicitly create each ArrowWriteContext object to avoid unintentional
        // call of the copy constructor. Otherwise, the buffers in the type of
        // shared_ptr will be shared among all contexts.
        parallel_column_write_contexts_.emplace_back(pool, arrow_properties_.get());
      }
    }
  }

  Status Init() {
    RETURN_NOT_OK(SchemaManifest::Make(writer_->schema(), /*schema_metadata=*/nullptr,
                                       default_arrow_reader_properties(),
                                       &schema_manifest_));
    has_finite_vector_ =
        std::any_of(schema_manifest_.schema_fields.begin(),
                    schema_manifest_.schema_fields.end(), [&](const SchemaField& field) {
                      return HasFiniteVector(schema_manifest_, field);
                    });
    return Status::OK();
  }

  Status NewRowGroup() override {
    RETURN_NOT_OK(CheckClosed());
    if (row_group_writer_ != nullptr) {
      PARQUET_CATCH_NOT_OK(row_group_writer_->Close());
    }
    PARQUET_CATCH_NOT_OK(row_group_writer_ = writer_->AppendRowGroup());
    return Status::OK();
  }

  Status Close() override {
    if (!closed_) {
      // Make idempotent
      closed_ = true;
      if (row_group_writer_ != nullptr) {
        PARQUET_CATCH_NOT_OK(row_group_writer_->Close());
      }
      PARQUET_CATCH_NOT_OK(writer_->Close());
    }
    return Status::OK();
  }

  Status CheckClosed() const {
    if (closed_) {
      return Status::Invalid("Operation on closed file");
    }
    return Status::OK();
  }

  Status WriteColumnChunk(const Array& data) override {
    // A bit awkward here since cannot instantiate ChunkedArray from const Array&
    auto chunk = ::arrow::MakeArray(data.data());
    auto chunked_array = std::make_shared<::arrow::ChunkedArray>(chunk);
    return WriteColumnChunk(chunked_array, 0, data.length());
  }

  Status ValidateFiniteVectorColumnChunkType(const DataType& data_type) const {
    const int column_index = row_group_writer_->current_column() + 1;
    const int leaf_count = CalculateLeafCount(&data_type);
    const SchemaField* first_root = nullptr;
    const SchemaField* last_root = nullptr;
    bool involves_vector = false;
    for (int leaf_offset = 0; leaf_offset < leaf_count; ++leaf_offset) {
      const SchemaField* schema_field = nullptr;
      RETURN_NOT_OK(
          schema_manifest_.GetColumnField(column_index + leaf_offset, &schema_field));
      const SchemaField* root_field = GetRootField(schema_manifest_, schema_field);
      if (root_field == last_root) {
        continue;
      }
      last_root = root_field;
      if (first_root == nullptr) {
        first_root = root_field;
      }
      if (HasFiniteVector(schema_manifest_, *root_field)) {
        involves_vector = true;
        if (root_field != first_root) {
          return Status::Invalid(
              "Input column spans multiple schema fields including a FINITE_VECTOR "
              "field");
        }
      }
    }
    if (!involves_vector || schema_ == nullptr) {
      return Status::OK();
    }
    ARROW_ASSIGN_OR_RAISE(auto field_indices,
                          schema_manifest_.GetFieldIndices({column_index}));
    if (field_indices.size() != 1 || field_indices[0] >= schema_->num_fields()) {
      return Status::OK();
    }
    const auto& expected_field = *schema_->field(field_indices[0]);
    if (!expected_field.type()->Equals(data_type, /*check_metadata=*/false)) {
      return Status::Invalid(
          "Column type ", data_type.ToString(), " does not match writer schema field '",
          expected_field.name(), "' (", expected_field.type()->ToString(), ")");
    }
    return Status::OK();
  }

  Status WriteColumnChunk(const std::shared_ptr<ChunkedArray>& data, int64_t offset,
                          int64_t size) override {
    RETURN_NOT_OK(CheckClosed());
    if (arrow_properties_->engine_version() == ArrowWriterProperties::V2 ||
        arrow_properties_->engine_version() == ArrowWriterProperties::V1) {
      if (row_group_writer_->buffered()) {
        return Status::Invalid("Cannot write column chunk into the buffered row group.");
      }
      if (has_finite_vector_) {
        RETURN_NOT_OK(ValidateFiniteVectorColumnChunkType(*data->type()));
      }
      ARROW_ASSIGN_OR_RAISE(std::unique_ptr<ArrowColumnWriterV2> writer,
                            ArrowColumnWriterV2::Make(
                                *data, offset, size, schema_manifest_, row_group_writer_,
                                /*start_leaf_column_index=*/-1, has_finite_vector_));
      return writer->Write(&column_write_context_, has_finite_vector_);
    }

    return Status::NotImplemented("Unknown engine version.");
  }

  Status WriteColumnChunk(const std::shared_ptr<::arrow::ChunkedArray>& data) override {
    return WriteColumnChunk(data, 0, data->length());
  }

  std::shared_ptr<::arrow::Schema> schema() const override { return schema_; }

  Status WriteTable(const Table& table, int64_t chunk_size) override {
    RETURN_NOT_OK(CheckClosed());
    RETURN_NOT_OK(table.Validate());

    if (chunk_size <= 0 && table.num_rows() > 0) {
      return Status::Invalid("chunk size per row_group must be greater than 0");
    } else if (!table.schema()->Equals(*schema_, false)) {
      return Status::Invalid("table schema does not match this writer's. table:'",
                             table.schema()->ToString(), "' this:'", schema_->ToString(),
                             "'");
    } else if (chunk_size > this->properties().max_row_group_length()) {
      chunk_size = this->properties().max_row_group_length();
    }

    auto WriteRowGroup = [&](int64_t offset, int64_t size) {
      RETURN_NOT_OK(NewRowGroup());
      for (int i = 0; i < table.num_columns(); i++) {
        RETURN_NOT_OK(WriteColumnChunk(table.column(i), offset, size));
      }
      return Status::OK();
    };

    if (table.num_rows() == 0) {
      // Append a row group with 0 rows
      RETURN_NOT_OK(
          WriteRowGroup(0, 0).OrElse([&](auto&&) { PARQUET_IGNORE_NOT_OK(Close()); }));
    }

    for (int chunk = 0; chunk * chunk_size < table.num_rows(); chunk++) {
      int64_t offset = chunk * chunk_size;
      RETURN_NOT_OK(WriteRowGroup(offset, std::min(chunk_size, table.num_rows() - offset))
                        .OrElse([&](auto&&) { PARQUET_IGNORE_NOT_OK(Close()); }));
    }
    return Status::OK();
  }

  Status NewBufferedRowGroup() override {
    RETURN_NOT_OK(CheckClosed());
    if (row_group_writer_ != nullptr) {
      PARQUET_CATCH_NOT_OK(row_group_writer_->Close());
    }
    PARQUET_CATCH_NOT_OK(row_group_writer_ = writer_->AppendBufferedRowGroup());
    return Status::OK();
  }

  Status ValidateFiniteVectorBatch(const RecordBatch& batch) const {
    std::vector<std::pair<std::shared_ptr<Array>, const SchemaField*>> targets;
    int column_index_start = 0;
    for (int i = 0; i < batch.num_columns(); ++i) {
      std::shared_ptr<Array> col = batch.column(i);
      const int leaf_count = CalculateLeafCount(col->type().get());
      if (leaf_count == 0) {
        continue;
      }
      if (column_index_start + leaf_count > schema_manifest_.descr->num_columns()) {
        return Status::Invalid("RecordBatch column ", i, " exceeds Parquet schema width");
      }
      const SchemaField* schema_field = nullptr;
      RETURN_NOT_OK(schema_manifest_.GetColumnField(column_index_start, &schema_field));
      const SchemaField* root_field = GetRootField(schema_manifest_, schema_field);
      if (HasFiniteVector(schema_manifest_, *root_field)) {
        targets.emplace_back(std::move(col), root_field);
      }
      column_index_start += leaf_count;
    }
    auto validate_col = [&](size_t idx) {
      return ValidateFiniteVectorArray(*targets[idx].first, schema_manifest_,
                                       *targets[idx].second);
    };
    if (arrow_properties_->use_threads() && targets.size() > 1) {
      auto group =
          ::arrow::internal::TaskGroup::MakeThreaded(arrow_properties_->executor());
      for (size_t idx = 0; idx < targets.size(); ++idx) {
        group->Append([&, idx]() { return validate_col(idx); });
      }
      return group->Finish();
    }
    for (size_t idx = 0; idx < targets.size(); ++idx) {
      RETURN_NOT_OK(validate_col(idx));
    }
    return Status::OK();
  }

  Status WriteRecordBatch(const RecordBatch& batch) override {
    RETURN_NOT_OK(CheckClosed());
    if (has_finite_vector_ && schema_ != nullptr &&
        !batch.schema()->Equals(*schema_, /*check_metadata=*/false)) {
      return Status::Invalid("RecordBatch schema does not match this writer's. batch:'",
                             batch.schema()->ToString(), "' this:'", schema_->ToString(),
                             "'");
    }
    if (batch.num_rows() == 0) {
      return Status::OK();
    }

    // Max number of rows allowed in a row group.
    const int64_t max_row_group_length = this->properties().max_row_group_length();
    if (has_finite_vector_) {
      RETURN_NOT_OK(ValidateFiniteVectorBatch(batch));
    }

    // Initialize a new buffered row group writer if necessary.
    if (row_group_writer_ == nullptr || !row_group_writer_->buffered() ||
        row_group_writer_->num_rows() >= max_row_group_length) {
      RETURN_NOT_OK(NewBufferedRowGroup());
    }

    auto WriteBatch = [&](int64_t offset, int64_t size) {
      std::vector<std::unique_ptr<ArrowColumnWriterV2>> writers;
      int column_index_start = 0;

      for (int i = 0; i < batch.num_columns(); i++) {
        ChunkedArray chunked_array{batch.column(i)};
        ARROW_ASSIGN_OR_RAISE(
            std::unique_ptr<ArrowColumnWriterV2> writer,
            ArrowColumnWriterV2::Make(chunked_array, offset, size, schema_manifest_,
                                      row_group_writer_, column_index_start,
                                      has_finite_vector_));
        column_index_start += writer->leaf_count();
        if (arrow_properties_->use_threads()) {
          writers.emplace_back(std::move(writer));
        } else {
          RETURN_NOT_OK(
              writer->Write(&column_write_context_, /*check_finite_vector=*/false));
        }
      }

      if (arrow_properties_->use_threads()) {
        DCHECK_EQ(parallel_column_write_contexts_.size(), writers.size());
        RETURN_NOT_OK(::arrow::internal::ParallelFor(
            static_cast<int>(writers.size()),
            [&](int i) {
              return writers[i]->Write(&parallel_column_write_contexts_[i],
                                       /*check_finite_vector=*/false);
            },
            arrow_properties_->executor()));
      }

      return Status::OK();
    };

    int64_t offset = 0;
    while (offset < batch.num_rows()) {
      const int64_t batch_size =
          std::min(max_row_group_length - row_group_writer_->num_rows(),
                   batch.num_rows() - offset);
      RETURN_NOT_OK(WriteBatch(offset, batch_size));
      offset += batch_size;

      // Flush current row group writer and create a new writer if it is full.
      if (row_group_writer_->num_rows() >= max_row_group_length &&
          offset < batch.num_rows()) {
        RETURN_NOT_OK(NewBufferedRowGroup());
      }
    }

    return Status::OK();
  }

  const WriterProperties& properties() const { return *writer_->properties(); }

  ::arrow::MemoryPool* memory_pool() const override {
    return column_write_context_.memory_pool;
  }

  const std::shared_ptr<FileMetaData> metadata() const override {
    return writer_->metadata();
  }

  /// \brief Append the key-value metadata to the file metadata
  ::arrow::Status AddKeyValueMetadata(
      const std::shared_ptr<const ::arrow::KeyValueMetadata>& key_value_metadata)
      override {
    PARQUET_CATCH_NOT_OK(writer_->AddKeyValueMetadata(key_value_metadata));
    return Status::OK();
  }

 private:
  friend class FileWriter;

  std::shared_ptr<::arrow::Schema> schema_;

  SchemaManifest schema_manifest_;

  std::unique_ptr<ParquetFileWriter> writer_;
  RowGroupWriter* row_group_writer_;
  ArrowWriteContext column_write_context_;
  std::shared_ptr<ArrowWriterProperties> arrow_properties_;
  bool closed_;
  bool has_finite_vector_ = false;

  /// If arrow_properties_.use_threads() is true, the vector size is equal to
  /// schema_->num_fields() to make it thread-safe. Otherwise, the vector is
  /// empty and column_write_context_ above is shared by all columns.
  std::vector<ArrowWriteContext> parallel_column_write_contexts_;
};

FileWriter::~FileWriter() {}

Status FileWriter::Make(::arrow::MemoryPool* pool,
                        std::unique_ptr<ParquetFileWriter> writer,
                        std::shared_ptr<::arrow::Schema> schema,
                        std::shared_ptr<ArrowWriterProperties> arrow_properties,
                        std::unique_ptr<FileWriter>* out) {
  std::unique_ptr<FileWriterImpl> impl(new FileWriterImpl(
      std::move(schema), pool, std::move(writer), std::move(arrow_properties)));
  RETURN_NOT_OK(impl->Init());
  *out = std::move(impl);
  return Status::OK();
}

Result<std::unique_ptr<FileWriter>> FileWriter::Open(
    const ::arrow::Schema& schema, ::arrow::MemoryPool* pool,
    std::shared_ptr<::arrow::io::OutputStream> sink,
    std::shared_ptr<WriterProperties> properties,
    std::shared_ptr<ArrowWriterProperties> arrow_properties) {
  std::shared_ptr<SchemaDescriptor> parquet_schema;
  RETURN_NOT_OK(
      ToParquetSchema(&schema, *properties, *arrow_properties, &parquet_schema));

  auto schema_node = std::static_pointer_cast<GroupNode>(parquet_schema->schema_root());

  std::shared_ptr<const KeyValueMetadata> metadata;
  RETURN_NOT_OK(GetSchemaMetadata(schema, pool, *arrow_properties, &metadata));

  std::unique_ptr<ParquetFileWriter> base_writer;
  PARQUET_CATCH_NOT_OK(base_writer = ParquetFileWriter::Open(std::move(sink), schema_node,
                                                             std::move(properties),
                                                             std::move(metadata)));

  std::unique_ptr<FileWriter> writer;
  auto schema_ptr = std::make_shared<::arrow::Schema>(schema);
  RETURN_NOT_OK(Make(pool, std::move(base_writer), std::move(schema_ptr),
                     std::move(arrow_properties), &writer));

  return writer;
}

Status WriteFileMetaData(const FileMetaData& file_metadata,
                         ::arrow::io::OutputStream* sink) {
  PARQUET_CATCH_NOT_OK(::parquet::WriteFileMetaData(file_metadata, sink));
  return Status::OK();
}

Status WriteMetaDataFile(const FileMetaData& file_metadata,
                         ::arrow::io::OutputStream* sink) {
  PARQUET_CATCH_NOT_OK(::parquet::WriteMetaDataFile(file_metadata, sink));
  return Status::OK();
}

Status WriteTable(const ::arrow::Table& table, ::arrow::MemoryPool* pool,
                  std::shared_ptr<::arrow::io::OutputStream> sink, int64_t chunk_size,
                  std::shared_ptr<WriterProperties> properties,
                  std::shared_ptr<ArrowWriterProperties> arrow_properties) {
  std::unique_ptr<FileWriter> writer;
  ARROW_ASSIGN_OR_RAISE(
      writer, FileWriter::Open(*table.schema(), pool, std::move(sink),
                               std::move(properties), std::move(arrow_properties)));
  RETURN_NOT_OK(writer->WriteTable(table, chunk_size));
  return writer->Close();
}

}  // namespace parquet::arrow
