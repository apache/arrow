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
#include <array>
#include <bit>
#include <cassert>
#include <cstdint>
#include <cstring>
#include <string>
#include <utility>

#include "arrow/status.h"
#include "arrow/util/bit_util.h"
#include "arrow/util/bitmap_ops.h"
#include "arrow/util/bitmap_reader.h"
#include "arrow/util/endian.h"
#include "arrow/util/logging.h"
#include "arrow/util/macros.h"
#include "arrow/util/visibility.h"

namespace arrow {
namespace internal {

struct BitRun {
  int64_t length;
  // Whether bits are set at this point.
  bool set;

  std::string ToString() const {
    return std::string("{Length: ") + std::to_string(length) +
           ", set=" + std::to_string(set) + "}";
  }
};

inline bool operator==(const BitRun& lhs, const BitRun& rhs) {
  return lhs.length == rhs.length && lhs.set == rhs.set;
}

inline bool operator!=(const BitRun& lhs, const BitRun& rhs) {
  return lhs.length != rhs.length || lhs.set != rhs.set;
}

class BitRunReaderLinear {
 public:
  BitRunReaderLinear() = default;

  BitRunReaderLinear(const uint8_t* bitmap, int64_t start_offset, int64_t length)
      : reader_(bitmap, start_offset, length) {}

  BitRun NextRun() {
    BitRun rl = {/*length=*/0, reader_.IsSet()};
    // Advance while the values are equal and not at the end of list.
    while (reader_.position() < reader_.length() && reader_.IsSet() == rl.set) {
      rl.length++;
      reader_.Next();
    }
    return rl;
  }

 private:
  BitmapReader reader_;
};

#if ARROW_LITTLE_ENDIAN
/// A convenience class for counting the number of contiguous set/unset bits
/// in a bitmap.
class ARROW_EXPORT BitRunReader {
 public:
  BitRunReader() = default;

  /// \brief Constructs new BitRunReader.
  ///
  /// \param[in] bitmap source data
  /// \param[in] start_offset bit offset into the source data
  /// \param[in] length number of bits to copy
  BitRunReader(const uint8_t* bitmap, int64_t start_offset, int64_t length);

  /// Returns a new BitRun containing the number of contiguous
  /// bits with the same value.  length == 0 indicates the
  /// end of the bitmap.
  BitRun NextRun() {
    if (ARROW_PREDICT_FALSE(position_ >= length_)) {
      return {/*length=*/0, false};
    }
    // This implementation relies on a efficient implementations of
    // std::countr_zero and assumes that runs are more often then
    // not.  The logic is to incrementally find the next bit change
    // from the current position.  This is done by zeroing all
    // bits in word_ up to position_ and using the TrailingZeroCount
    // to find the index of the next set bit.

    // The runs alternate on each call, so flip the bit.
    current_run_bit_set_ = !current_run_bit_set_;

    int64_t start_position = position_;
    int64_t start_bit_offset = start_position & 63;
    // Invert the word for proper use of std::countr_zero and
    // clear bits so std::countr_zero can do it magic.
    word_ = ~word_ & ~bit_util::LeastSignificantBitMask<uint64_t>(start_bit_offset);

    // Go  forward until the next change from unset to set.
    int64_t new_bits = std::countr_zero(word_) - start_bit_offset;
    position_ += new_bits;

    if (ARROW_PREDICT_FALSE(bit_util::IsMultipleOf64(position_)) &&
        ARROW_PREDICT_TRUE(position_ < length_)) {
      // Continue extending position while we can advance an entire word.
      // (updates position_ accordingly).
      AdvanceUntilChange();
    }

    return {/*length=*/position_ - start_position, current_run_bit_set_};
  }

 private:
  void AdvanceUntilChange() {
    int64_t new_bits = 0;
    do {
      // Advance the position of the bitmap for loading.
      bitmap_ += sizeof(uint64_t);
      LoadNextWord();
      new_bits = std::countr_zero(word_);
      // Continue calculating run length.
      position_ += new_bits;
    } while (ARROW_PREDICT_FALSE(bit_util::IsMultipleOf64(position_)) &&
             ARROW_PREDICT_TRUE(position_ < length_) && new_bits > 0);
  }

  void LoadNextWord() { return LoadWord(length_ - position_); }

  // Helper method for Loading the next word.
  void LoadWord(int64_t bits_remaining) {
    word_ = 0;
    // we need at least an extra byte in this case.
    if (ARROW_PREDICT_TRUE(bits_remaining >= 64)) {
      std::memcpy(&word_, bitmap_, 8);
    } else {
      int64_t bytes_to_load = bit_util::BytesForBits(bits_remaining);
      auto word_ptr = reinterpret_cast<uint8_t*>(&word_);
      std::memcpy(word_ptr, bitmap_, bytes_to_load);
      // Ensure stoppage at last bit in bitmap by reversing the next higher
      // order bit.
      bit_util::SetBitTo(word_ptr, bits_remaining,
                         !bit_util::GetBit(word_ptr, bits_remaining - 1));
    }

    // Two cases:
    //   1. For unset, std::countr_zero works naturally so we don't
    //   invert the word.
    //   2. Otherwise invert so we can use std::countr_zero.
    if (current_run_bit_set_) {
      word_ = ~word_;
    }
  }
  const uint8_t* bitmap_;
  int64_t position_;
  int64_t length_;
  uint64_t word_;
  bool current_run_bit_set_;
};
#else
using BitRunReader = BitRunReaderLinear;
#endif

struct SetBitRun {
  int64_t position;
  int64_t length;

  bool AtEnd() const { return length == 0; }

  std::string ToString() const {
    return std::string("{pos=") + std::to_string(position) +
           ", len=" + std::to_string(length) + "}";
  }

  bool operator==(const SetBitRun& other) const {
    return position == other.position && length == other.length;
  }
  bool operator!=(const SetBitRun& other) const {
    return position != other.position || length != other.length;
  }
};

template <bool Reverse>
class BaseSetBitRunReader {
 public:
  /// \brief Constructs new SetBitRunReader.
  ///
  /// \param[in] bitmap source data
  /// \param[in] start_offset bit offset into the source data
  /// \param[in] length number of bits to copy
  ARROW_NOINLINE
  BaseSetBitRunReader(const uint8_t* bitmap, int64_t start_offset, int64_t length)
      : bitmap_(util::MakeNonNull(bitmap)), length_(length), bits_remaining_(length) {
    if (Reverse) {
      bitmap_ += (start_offset + length) / 8;
      const auto end_bit_offset = static_cast<int8_t>((start_offset + length) % 8);
      if (length > 0 && end_bit_offset) {
        // Get LSBs from last byte
        ++bitmap_;
        word_length_ = static_cast<int32_t>(std::min<int64_t>(length, end_bit_offset));
        bits_remaining_ -= word_length_;
        SetRunBoundaries(LoadPartialWord(8 - end_bit_offset, word_length_));
      }
    } else {
      bitmap_ += start_offset / 8;
      const auto bit_offset = static_cast<int8_t>(start_offset % 8);
      if (length > 0 && bit_offset) {
        // Get MSBs from first byte
        word_length_ = static_cast<int32_t>(std::min<int64_t>(length, 8 - bit_offset));
        bits_remaining_ -= word_length_;
        SetRunBoundaries(LoadPartialWord(bit_offset, word_length_));
      }
    }
  }

  // Keep the caller's loop small by default. NextRunInline() lets callers
  // reuse cached run boundaries without a call per run. Refilling the cache
  // and extending a run across words stay out of line in both cases.
  ARROW_NOINLINE SetBitRun NextRun() { return NextRunInline(); }

  ARROW_FORCE_INLINE SetBitRun NextRunInline() {
    if (run_ends_ != 0) {
      return PopRun();
    }
    if (bits_remaining_ == 0) {
      return {.position = 0, .length = 0};
    }
    return Refill();
  }

 private:
  static int FirstSetBit(uint64_t word) {
    if constexpr (Reverse) {
      return std::countl_zero(word);
    } else {
      return std::countr_zero(word);
    }
  }

  static uint64_t ClearFirstSetBit(uint64_t word, int bit) {
    if constexpr (Reverse) {
      return word ^ ((uint64_t{1} << 63) >> bit);
    } else {
      return word & (word - 1);
    }
  }

  void SetRunBoundaries(uint64_t word) {
    // Each mask marks the first or last set bit of every run in scan order.
    // The run reaching the end of this word may extend into the next word.
    if constexpr (Reverse) {
      run_starts_ = word & ~(word >> 1);
      run_ends_ = word & ~(word << 1);
    } else {
      run_starts_ = word & ~(word << 1);
      run_ends_ = word & ~(word >> 1);
    }
  }

  SetBitRun MakeRun(int64_t start, int64_t length) const {
    if constexpr (Reverse) {
      return {.position = length_ - start - length, .length = length};
    } else {
      return {.position = start, .length = length};
    }
  }

  ARROW_FORCE_INLINE SetBitRun PopRun() {
    const int first = FirstSetBit(run_starts_);
    // Equal masks mean every pending run in the word is a single set bit.
    const bool single_bits = run_starts_ == run_ends_;
    const int last = single_bits ? first : FirstSetBit(run_ends_);
    run_starts_ = ClearFirstSetBit(run_starts_, first);
    if (Reverse && single_bits) {
      run_ends_ = run_starts_;
    } else {
      run_ends_ = ClearFirstSetBit(run_ends_, last);
    }
    const int64_t start = length_ - bits_remaining_ - word_length_ + first;
    const int64_t length = last - first + 1;
    if (last + 1 == word_length_ && bits_remaining_ > 0) {
      return ExtendRun(start, length);
    }
    return MakeRun(start, length);
  }

  ARROW_NOINLINE SetBitRun Refill() {
    // Keep the cursor local while skipping consecutive zero words.
    const uint8_t* next = bitmap_;
    int64_t remaining = bits_remaining_;
    uint64_t word = 0;
    while (remaining >= 64 && word == 0) {
      word = LoadFullWord(next);
      remaining -= 64;
    }
    bitmap_ = next;
    bits_remaining_ = remaining;
    if (word == 0) {
      return RefillTail();
    }
    word_length_ = 64;
    if (word == UINT64_MAX) {
      return ExtendRun(length_ - remaining - 64, 64);
    }
    SetRunBoundaries(word);
    return PopRun();
  }

  // Refill() is the only caller. Keep the tail out of line so the compiler can
  // use a constant word length of 64 in PopRun() on the full-word path and
  // avoid saving extra registers on every refill.
  ARROW_NOINLINE SetBitRun RefillTail() {
    if (bits_remaining_ > 0) {
      word_length_ = static_cast<int32_t>(bits_remaining_);
      const uint64_t word = LoadPartialWord(0, bits_remaining_);
      bits_remaining_ = 0;
      if (word != 0) {
        SetRunBoundaries(word);
        return PopRun();
      }
    }
    return {.position = 0, .length = 0};
  }

  ARROW_NOINLINE SetBitRun ExtendRun(int64_t start, int64_t length) {
    while (bits_remaining_ >= 64) {
      const uint64_t word = LoadFullWord(bitmap_);
      bits_remaining_ -= 64;
      if (word != UINT64_MAX) {
        word_length_ = 64;
        return ExtendRunInWord(word, start, length);
      }
      length += 64;
    }
    if (bits_remaining_ > 0) {
      word_length_ = static_cast<int32_t>(bits_remaining_);
      const uint64_t word = LoadPartialWord(0, bits_remaining_);
      bits_remaining_ = 0;
      return ExtendRunInWord(word, start, length);
    }
    return MakeRun(start, length);
  }

  SetBitRun ExtendRunInWord(uint64_t word, int64_t start, int64_t length) {
    const int ones = FirstSetBit(~word);
    // Keep the runs after the leading ones for subsequent calls to NextRun.
    if (ones < word_length_) {
      SetRunBoundaries(word);
      if (ones > 0) {
        run_starts_ = ClearFirstSetBit(run_starts_, 0);
        run_ends_ = ClearFirstSetBit(run_ends_, ones - 1);
      }
    }
    return MakeRun(start, length + ones);
  }

  // Take the cursor explicitly so Refill can skip zero words without updating
  // bitmap_ on every load, while ExtendRun can advance bitmap_ directly.
  static uint64_t LoadFullWord(const uint8_t*& bitmap) {
    uint64_t word;
    if constexpr (Reverse) {
      bitmap -= 8;
    }
    memcpy(&word, bitmap, 8);
    if constexpr (!Reverse) {
      bitmap += 8;
    }
    return bit_util::ToLittleEndian(word);
  }

  // Inlining the variable-size memcpy can add stack protection to ExtendRun()
  // even when it only reads full words.
  ARROW_NOINLINE uint64_t LoadPartialWord(int8_t bit_offset, int64_t num_bits) {
    assert(num_bits > 0);
    uint64_t word = 0;
    const int64_t num_bytes = bit_util::BytesForBits(num_bits);
    if constexpr (Reverse) {
      // Read in the most significant bytes of the word
      bitmap_ -= num_bytes;
      memcpy(reinterpret_cast<char*>(&word) + 8 - num_bytes, bitmap_, num_bytes);
      // XXX MostSignificantBitmask
      return (bit_util::ToLittleEndian(word) << bit_offset) &
             ~bit_util::LeastSignificantBitMask<uint64_t>(64 - num_bits);
    } else {
      memcpy(&word, bitmap_, num_bytes);
      bitmap_ += num_bytes;
      return (bit_util::ToLittleEndian(word) >> bit_offset) &
             bit_util::LeastSignificantBitMask<uint64_t>(num_bits);
    }
  }

  const uint8_t* bitmap_;
  const int64_t length_;
  int64_t bits_remaining_;  // Bits beyond the current word.
  uint64_t run_starts_{0};
  uint64_t run_ends_{0};
  int32_t word_length_{0};
};

using SetBitRunReader = BaseSetBitRunReader</*Reverse=*/false>;
using ReverseSetBitRunReader = BaseSetBitRunReader</*Reverse=*/true>;

// Functional-style bit run visitors.

template <typename Visit>
inline Status VisitBitRuns(const uint8_t* bitmap, int64_t offset, int64_t length,
                           Visit&& visit) {
  if (bitmap == NULLPTR) {
    // Assuming all set (as in a null bitmap)
    return visit(static_cast<int64_t>(0), length, true);
  }
  BitRunReader reader(bitmap, offset, length);
  int64_t position = 0;
  while (true) {
    const auto run = reader.NextRun();
    if (run.length == 0) {
      break;
    }
    ARROW_RETURN_NOT_OK(visit(position, run.length, run.set));
    position += run.length;
  }
  return Status::OK();
}

// The constructor runs once per scan and stays out of line. Both visitors
// default to NextRun() to give the compiler room to inline and vectorize the
// callback. Use kInlineNextRun when short runs leave little work per call.
template <bool kInlineNextRun = false, typename Visit>
inline Status VisitSetBitRuns(const uint8_t* bitmap, int64_t offset, int64_t length,
                              Visit&& visit) {
  if (bitmap == NULLPTR) {
    // Assuming all set (as in a null bitmap)
    return visit(static_cast<int64_t>(0), static_cast<int64_t>(length));
  }
  SetBitRunReader reader(bitmap, offset, length);
  while (true) {
    const auto run = kInlineNextRun ? reader.NextRunInline() : reader.NextRun();
    if (run.length == 0) {
      break;
    }
    ARROW_RETURN_NOT_OK(visit(run.position, run.length));
  }
  return Status::OK();
}

template <bool kInlineNextRun = false, typename Visit>
inline void VisitSetBitRunsVoid(const uint8_t* bitmap, int64_t offset, int64_t length,
                                Visit&& visit) {
  if (bitmap == NULLPTR) {
    // Assuming all set (as in a null bitmap)
    visit(static_cast<int64_t>(0), static_cast<int64_t>(length));
    return;
  }
  SetBitRunReader reader(bitmap, offset, length);
  while (true) {
    const auto run = kInlineNextRun ? reader.NextRunInline() : reader.NextRun();
    if (run.length == 0) {
      break;
    }
    visit(run.position, run.length);
  }
}

template <typename Visit>
inline Status VisitSetBitRuns(const std::shared_ptr<Buffer>& bitmap, int64_t offset,
                              int64_t length, Visit&& visit) {
  return VisitSetBitRuns(bitmap ? bitmap->data() : NULLPTR, offset, length,
                         std::forward<Visit>(visit));
}

template <typename Visit>
inline void VisitSetBitRunsVoid(const std::shared_ptr<Buffer>& bitmap, int64_t offset,
                                int64_t length, Visit&& visit) {
  VisitSetBitRunsVoid(bitmap ? bitmap->data() : NULLPTR, offset, length,
                      std::forward<Visit>(visit));
}

template <typename Visit>
inline Status VisitTwoSetBitRuns(const uint8_t* left_bitmap, int64_t left_offset,
                                 const uint8_t* right_bitmap, int64_t right_offset,
                                 int64_t length, Visit&& visit) {
  if (length == 0) {
    return Status::OK();
  }
  if (left_bitmap == NULLPTR) {
    return VisitSetBitRuns(right_bitmap, right_offset, length,
                           std::forward<Visit>(visit));
  }
  if (right_bitmap == NULLPTR) {
    return VisitSetBitRuns(left_bitmap, left_offset, length, std::forward<Visit>(visit));
  }

  constexpr int64_t kBitmapChunkLength = 4096;  // 512 bytes of scratch space on stack
  std::array<uint8_t, bit_util::BytesForBits(kBitmapChunkLength)> bitmap_chunk;

  int64_t offset = 0;
  while (offset < length) {
    const auto chunk_length = std::min(kBitmapChunkLength, length - offset);
    BitmapAnd(left_bitmap, left_offset + offset, right_bitmap, right_offset + offset,
              chunk_length,
              /*out_offset=*/0, bitmap_chunk.data());

    auto visit_with_offset = [&](int64_t position_in_chunk, int64_t run_length) {
      return visit(position_in_chunk + offset, run_length);
    };

    ARROW_RETURN_NOT_OK(VisitSetBitRuns(bitmap_chunk.data(), /*offset=*/0, chunk_length,
                                        std::move(visit_with_offset)));
    offset += chunk_length;
  }
  return Status::OK();
}

template <typename Visit>
inline Status VisitTwoBitRuns(const uint8_t* left_bitmap, int64_t left_offset,
                              const uint8_t* right_bitmap, int64_t right_offset,
                              int64_t length, Visit&& visit) {
  int64_t output_position = 0;
  ARROW_RETURN_NOT_OK(VisitTwoSetBitRuns(
      left_bitmap, left_offset, right_bitmap, right_offset, length,
      [&](int64_t position, int64_t run_length) {
        if (output_position < position) {
          ARROW_RETURN_NOT_OK(visit(output_position, position - output_position, false));
        }
        ARROW_RETURN_NOT_OK(visit(position, run_length, true));
        output_position = position + run_length;
        return Status::OK();
      }));
  if (output_position < length) {
    return visit(output_position, length - output_position, false);
  }
  return Status::OK();
}

template <typename Visit>
inline void VisitTwoBitRunsVoid(const uint8_t* left_bitmap, int64_t left_offset,
                                const uint8_t* right_bitmap, int64_t right_offset,
                                int64_t length, Visit&& visit) {
  ARROW_CHECK_OK(VisitTwoBitRuns(left_bitmap, left_offset, right_bitmap, right_offset,
                                 length, [&](int64_t position, int64_t length, bool set) {
                                   visit(position, length, set);
                                   return Status::OK();
                                 }));
}

template <typename Visit>
inline void VisitTwoSetBitRunsVoid(const uint8_t* left_bitmap, int64_t left_offset,
                                   const uint8_t* right_bitmap, int64_t right_offset,
                                   int64_t length, Visit&& visit) {
  ARROW_CHECK_OK(VisitTwoSetBitRuns(left_bitmap, left_offset, right_bitmap, right_offset,
                                    length, [&](int64_t position, int64_t length) {
                                      visit(position, length);
                                      return Status::OK();
                                    }));
}

}  // namespace internal
}  // namespace arrow
