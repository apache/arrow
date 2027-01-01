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

#include <cstdint>
#include <memory>
#include <vector>

#include "arrow/array/data.h"
#include "arrow/buffer_builder.h"
#include "arrow/compute/api_vector.h"
#include "arrow/compute/kernels/vector_selection_internal.h"
#include "arrow/memory_pool.h"
#include "arrow/status.h"
#include "arrow/type.h"
#include "arrow/util/visibility.h"

namespace arrow {
namespace compute {
namespace internal {

const TakeOptions* GetDefaultTakeOptions();

std::unique_ptr<Function> MakeTakeMetaFunction();

void PopulateTakeKernels(std::vector<SelectionKernelData>* out);

/// The largest number of bytes or elements an array with 32-bit offsets holds in
/// the output of a take: the builders' limit, kBinaryMemoryLimit (arrow/type.h)
constexpr int64_t kTakeOffsetLimit = kBinaryMemoryLimit;

/// An array in the output of a take whose size is limited by 32-bit offsets: the
/// data of a binary-like array, or the elements of a list-like array, at the top
/// level or nested in the values' type.  The steps map a range of top-level slots
/// to the bytes or elements that the take copies for them.
struct TakeOutputLimit {
  struct Step {
    // kAffine maps a slot x to x * scale + shift (fixed-size lists, struct and
    // sparse union offsets).  kDenseUnion maps a slot of a dense union to its slot
    // in one child, through `type_ids` and the value offsets in `offsets`, or to
    // nothing when the slot is in another child; it has scale 1
    enum Kind { kOffsets32, kOffsets64, kAffine, kDenseUnion };
    Kind kind;
    const void* offsets;
    int64_t scale;
    int64_t shift;
    // The number of slots of the array whose offsets a kOffsets or kDenseUnion step
    // reads
    int64_t length = 0;
    // For kDenseUnion: the union's type ids, and the type code of the child
    const int8_t* type_ids = NULLPTR;
    int8_t type_code = 0;
  };

  const DataType* type;
  std::vector<Step> steps;

  /// The number of bytes or elements copied for the top-level slots [begin, end)
  int64_t Size(int64_t begin, int64_t end) const;

  /// The largest Size(i, i + 1) over the top-level slots [0, length)
  int64_t MaxSlotSize(int64_t length) const;

  /// An upper bound of MaxSlotSize(), the product of how much each step can grow
  /// one slot: its scale, or the largest slot of the array whose offsets it reads.
  /// Each of these is a loop over one offsets buffer, which the compiler vectorizes.
  int64_t MaxSlotSizeBound() const;
};

/// \brief Where to cut the output of a take so that each chunk fits the 32-bit
/// offsets of every array in it
///
/// Made once per values array, it splits any number of index arrays (one per
/// output chunk).  The cuts follow from the values and the indices alone: bounds
/// from the values settle the common case without a pass over the indices;
/// otherwise one pass adds up the size of each selected slot and cuts just before
/// a limit would be exceeded, so that each chunk is as long as possible.
class ARROW_EXPORT TakeOutputSplitter {
 public:
  /// \param[in] values the values of the take
  /// \param[in] num_indices the number of indices of all the Split calls, which
  /// decides whether a pass over the values to bound the size of one slot pays off
  /// \param[in] pool the take's memory pool, for the splitter's work memory
  /// \param[in] limit the largest size of an array in an output chunk, at most
  /// kTakeOffsetLimit
  TakeOutputSplitter(const ArraySpan& values, int64_t num_indices, MemoryPool* pool,
                     int64_t limit = kTakeOffsetLimit);

  /// \brief Compute the end of each output chunk of a take of `indices`
  ///
  /// \param[in] indices the indices, of an integer type
  /// \param[in] boundscheck whether to check that `indices` are in bounds
  /// \param[out] ends the end of each chunk: {indices.length} for one chunk
  /// \return IndexError if `boundscheck` is set and an index is out of bounds,
  /// Invalid if one slot alone exceeds a limit
  Status Split(const ArraySpan& indices, bool boundscheck, std::vector<int64_t>* ends);

 private:
  // Whether every limit holds for any `chunk_length` indices: from the total size
  // of each limited array, or, when the values are not much longer than all the
  // indices to split, from the largest size of one slot
  bool FitsWithoutPass(int64_t chunk_length);

  template <typename IndexCType>
  Status SplitIndices(const ArraySpan& indices, std::vector<int64_t>* ends);

  // Whether the only limit is one 32-bit offsets buffer indexed by the top-level slot
  // (the values' own, or those of an unsliced struct's only limited field):
  // SplitIndices then uses SplitByTopLevelOffsets, otherwise SplitByLimits
  bool HasOnlyTopLevelOffsets() const;

  template <typename IndexCType>
  Status SplitByTopLevelOffsets(const ArraySpan& indices, std::vector<int64_t>* ends);

  template <typename IndexCType>
  Status SplitByLimits(const ArraySpan& indices, std::vector<int64_t>* ends);

  ArraySpan values_;
  int64_t num_indices_;
  int64_t limit_;
  std::vector<TakeOutputLimit> limits_;
  // Whether the values have null slots below which the take copies nothing, which
  // the pass then counts as empty
  bool skip_null_slots_;
  // An upper bound of the largest size of one slot for each limit, computed when
  // first needed
  std::vector<int64_t> max_slot_size_bounds_;
  // The largest size of one slot for each limit, computed when first needed, if
  // the bounds do not settle it
  std::vector<int64_t> max_slot_sizes_;
  // For each limit, the size of each top-level slot, clamped to limit + 1: built
  // when the pass of SplitByLimits first runs, if the values are not much longer
  // than all the indices to split, as one slice per limit of slot_sizes_buffer_
  BufferBuilder slot_sizes_buffer_;
  std::vector<int32_t*> slot_sizes_;
};

}  // namespace internal
}  // namespace compute
}  // namespace arrow
