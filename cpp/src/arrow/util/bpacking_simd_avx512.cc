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

#include <immintrin.h>

#include <array>
#include <type_traits>

#include "arrow/util/bpacking_dispatch_internal.h"
#include "arrow/util/bpacking_internal.h"
#include "arrow/util/bpacking_simd512_generated_internal.h"
#include "arrow/util/bpacking_simd_internal.h"

namespace arrow::internal::bpacking {
namespace {

enum class Route { Bytes, Words, DwordLeft, WordLeft, Pair };

template <int kWidth, Route kRoute>
ARROW_FORCE_INLINE __m512i Decode(__m512i packed) {
  if constexpr (kRoute == Route::Bytes) {
    return _mm512_cvtepu8_epi32(_mm512_castsi512_si128(packed));
  } else if constexpr (kRoute == Route::Words) {
    return _mm512_cvtepu16_epi32(_mm512_castsi512_si256(packed));
  } else {
    constexpr bool kWord = kRoute == Route::WordLeft;
    constexpr bool kLeft = kRoute == Route::DwordLeft || kRoute == Route::WordLeft;
    constexpr int kStride = kWord ? 16 : 32;
    // Select each field's starting dword, or two adjacent halfwords when
    // a 16-bit boundary is close enough to contain the field in 32 bits.
    constexpr auto indices = [] {
      std::array<uint32_t, 16> a{};
      for (int i = 0; i < 16; ++i) {
        const uint32_t j = i * kWidth / kStride;
        a[i] = kWord ? (j | ((j + 1) << 16)) : j;
      }
      return a;
    }();
    constexpr auto shifts = [] {
      std::array<uint32_t, 16> a{};
      for (int i = 0; i < 16; ++i) {
        const int shift = i * kWidth % kStride;
        a[i] = kLeft ? 32 - kWidth - shift : shift;
      }
      return a;
    }();
    const auto idx = _mm512_loadu_si512(indices.data());
    const auto counts = _mm512_loadu_si512(shifts.data());
    const auto words = kWord ? _mm512_permutexvar_epi16(idx, packed)
                             : _mm512_permutexvar_epi32(idx, packed);
    if constexpr (kLeft) {
      // Align the high bit, then shift out the neighboring field.
      return _mm512_srli_epi32(_mm512_sllv_epi32(words, counts), 32 - kWidth);
    }
    auto value = _mm512_srlv_epi32(words, counts);
    if constexpr (kRoute == Route::Pair) {
      const auto next = _mm512_add_epi32(idx, _mm512_set1_epi32(1));
      const auto high = _mm512_permutexvar_epi32(next, packed);
      const auto left = _mm512_sub_epi32(_mm512_set1_epi32(32), counts);
      value = _mm512_or_si512(value, _mm512_sllv_epi32(high, left));
    }
    return _mm512_and_si512(value, _mm512_set1_epi32((1U << kWidth) - 1));
  }
}

template <int kWidth, Route kRoute, bool kNarrow = false>
void Unpack32(const uint8_t* in, uint32_t* out, int count) {
  static_assert(kWidth > 0 && kWidth < 32);
  constexpr int kBytes = 2 * kWidth;
  while (count >= 16) {
    __m512i packed;
    if constexpr (!kNarrow) {
      packed = _mm512_maskz_loadu_epi8((uint64_t{1} << kBytes) - 1, in);
    } else if constexpr (kBytes == 2) {
      packed = _mm512_zextsi128_si512(_mm_loadu_si16(in));
    } else if constexpr (kBytes == 4) {
      packed = _mm512_zextsi128_si512(_mm_loadu_si32(in));
    } else if constexpr (kBytes == 8) {
      packed = _mm512_zextsi128_si512(_mm_loadu_si64(in));
    } else if constexpr (kBytes == 16) {
      packed =
          _mm512_zextsi128_si512(_mm_loadu_si128(reinterpret_cast<const __m128i*>(in)));
    } else {
      static_assert(kBytes == 32);
      packed = _mm512_zextsi256_si512(
          _mm256_loadu_si256(reinterpret_cast<const __m256i*>(in)));
    }
    _mm512_storeu_si512(out, Decode<kWidth, kRoute>(packed));
    in += kBytes;
    out += 16;
    count -= 16;
  }
  if (count > 0) {
    // Masked load: never read past the last byte holding a needed bit.
    const auto bytes = (static_cast<unsigned>(count) * kWidth + 7) / 8;
    const auto packed = _mm512_maskz_loadu_epi8((uint64_t{1} << bytes) - 1, in);
    _mm512_mask_storeu_epi32(out, static_cast<__mmask16>((1U << count) - 1),
                             Decode<kWidth, kRoute>(packed));
  }
}

using Unpack32Func = void (*)(const uint8_t*, uint32_t*, int);
constexpr Unpack32Func kUnpack32[] = {
    &Unpack32<1, Route::DwordLeft, true>, &Unpack32<2, Route::DwordLeft, true>,
    &Unpack32<3, Route::WordLeft>,        &Unpack32<4, Route::WordLeft, true>,
    &Unpack32<5, Route::WordLeft>,        &Unpack32<6, Route::WordLeft>,
    &Unpack32<7, Route::WordLeft>,        &Unpack32<8, Route::Bytes, true>,
    &Unpack32<9, Route::WordLeft>,        &Unpack32<10, Route::WordLeft>,
    &Unpack32<11, Route::Pair>,           &Unpack32<12, Route::WordLeft>,
    &Unpack32<13, Route::WordLeft>,       &Unpack32<14, Route::WordLeft>,
    &Unpack32<15, Route::WordLeft>,       &Unpack32<16, Route::Words, true>,
    &Unpack32<17, Route::WordLeft>,       &Unpack32<18, Route::WordLeft>,
    &Unpack32<19, Route::Pair>,           &Unpack32<20, Route::WordLeft>,
    &Unpack32<21, Route::Pair>,           &Unpack32<22, Route::Pair>,
    &Unpack32<23, Route::Pair>,           &Unpack32<24, Route::WordLeft>,
    &Unpack32<25, Route::Pair>,           &Unpack32<26, Route::Pair>,
    &Unpack32<27, Route::Pair>,           &Unpack32<28, Route::Pair>,
    &Unpack32<29, Route::Pair>,           &Unpack32<30, Route::Pair>,
    &Unpack32<31, Route::Pair>,
};

}  // namespace

template <typename Uint>
void unpack_avx512(const uint8_t* in, Uint* out, const UnpackOptions& opts) {
  if constexpr (std::is_same_v<Uint, uint32_t>) {
    if (opts.bit_offset == 0 && opts.bit_width > 0 && opts.bit_width < 32) {
      ARROW_DCHECK_GE(opts.batch_size, 0);
      ARROW_DCHECK(opts.max_read_bytes < 0 ||
                   opts.max_read_bytes >=
                       bit_util::BytesForBits(static_cast<int64_t>(opts.batch_size) *
                                              opts.bit_width));
      return kUnpack32[opts.bit_width - 1](in, out, opts.batch_size);
    }
  }
  return unpack_jump<Simd512UnpackerForWidth>(in, out, opts);
}

template void unpack_avx512<bool>(const uint8_t*, bool*, const UnpackOptions&);
template void unpack_avx512<uint8_t>(const uint8_t*, uint8_t*, const UnpackOptions&);
template void unpack_avx512<uint16_t>(const uint8_t*, uint16_t*, const UnpackOptions&);
template void unpack_avx512<uint32_t>(const uint8_t*, uint32_t*, const UnpackOptions&);
template void unpack_avx512<uint64_t>(const uint8_t*, uint64_t*, const UnpackOptions&);

}  // namespace arrow::internal::bpacking
