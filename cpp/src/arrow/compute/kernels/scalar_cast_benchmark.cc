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

#include "benchmark/benchmark.h"

#include <random>
#include <vector>

#include "arrow/array/array_dict.h"
#include "arrow/array/builder_base.h"
#include "arrow/compute/cast.h"
#include "arrow/scalar.h"
#include "arrow/testing/gtest_util.h"
#include "arrow/testing/random.h"
#include "arrow/util/benchmark_util.h"

namespace arrow {
namespace compute {

constexpr auto kSeed = 0x94378165;

template <typename InputType, typename CType = typename InputType::c_type>
static void BenchmarkNumericCast(benchmark::State& state,
                                 std::shared_ptr<DataType> to_type,
                                 const CastOptions& options, CType min, CType max) {
  GenericItemsArgs args(state);
  random::RandomArrayGenerator rand(kSeed);
  auto array = rand.Numeric<InputType>(args.size, min, max, args.null_proportion);
  for (auto _ : state) {
    ABORT_NOT_OK(Cast(array, to_type, options));
  }
}

template <typename InputType, typename CType = typename InputType::c_type>
static void BenchmarkFloatingToIntegerCast(benchmark::State& state,
                                           std::shared_ptr<DataType> from_type,
                                           std::shared_ptr<DataType> to_type,
                                           const CastOptions& options, CType min,
                                           CType max) {
  GenericItemsArgs args(state);
  random::RandomArrayGenerator rand(kSeed);
  auto array = rand.Numeric<InputType>(args.size, min, max, args.null_proportion);

  std::shared_ptr<Array> values_as_float = *Cast(*array, from_type);

  for (auto _ : state) {
    ABORT_NOT_OK(Cast(values_as_float, to_type, options));
  }
}

std::vector<int64_t> g_data_sizes = {kL2Size};

void CastSetArgs(benchmark::internal::Benchmark* bench) {
  for (int64_t size : g_data_sizes) {
    for (auto nulls : std::vector<ArgsType>({1000, 10, 2, 1, 0})) {
      bench->Args({static_cast<ArgsType>(size), nulls});
    }
  }
}

static constexpr int32_t kInt32Min = std::numeric_limits<int32_t>::min();
static constexpr int32_t kInt32Max = std::numeric_limits<int32_t>::max();

static void CastInt64ToInt32Safe(benchmark::State& state) {
  BenchmarkNumericCast<Int64Type>(state, int32(), CastOptions::Safe(), kInt32Min,
                                  kInt32Max);
}

static void CastInt64ToInt32Unsafe(benchmark::State& state) {
  BenchmarkNumericCast<Int64Type>(state, int32(), CastOptions::Unsafe(), kInt32Min,
                                  kInt32Max);
}

static void CastUInt32ToInt32Safe(benchmark::State& state) {
  BenchmarkNumericCast<UInt32Type>(state, int32(), CastOptions::Safe(), 0, kInt32Max);
}

static void CastInt64ToDoubleSafe(benchmark::State& state) {
  BenchmarkNumericCast<Int64Type>(state, float64(), CastOptions::Safe(), 0, 1000);
}

static void CastInt64ToDoubleUnsafe(benchmark::State& state) {
  BenchmarkNumericCast<Int64Type>(state, float64(), CastOptions::Unsafe(), 0, 1000);
}

static void CastDoubleToInt32Safe(benchmark::State& state) {
  BenchmarkFloatingToIntegerCast<Int32Type>(state, float64(), int32(),
                                            CastOptions::Safe(), -1000, 1000);
}

static void CastDoubleToInt32Unsafe(benchmark::State& state) {
  BenchmarkFloatingToIntegerCast<Int32Type>(state, float64(), int32(),
                                            CastOptions::Unsafe(), -1000, 1000);
}

BENCHMARK(CastInt64ToInt32Safe)->Apply(CastSetArgs);
BENCHMARK(CastInt64ToInt32Unsafe)->Apply(CastSetArgs);
BENCHMARK(CastUInt32ToInt32Safe)->Apply(CastSetArgs);

BENCHMARK(CastInt64ToDoubleSafe)->Apply(CastSetArgs);
BENCHMARK(CastInt64ToDoubleUnsafe)->Apply(CastSetArgs);
BENCHMARK(CastDoubleToInt32Safe)->Apply(CastSetArgs);
BENCHMARK(CastDoubleToInt32Unsafe)->Apply(CastSetArgs);

struct CastExamples {
  std::shared_ptr<DataType> input_type;
  std::shared_ptr<DataType> output_type;
  const char* inputs;
  const char* expected;
};

// Arguments are the batch size and percentage of nulls.
template <int64_t NullPercent>
static void CastArrayArgs(benchmark::internal::Benchmark* bench) {
#ifdef ARROW_BUILD_DETAILED_BENCHMARKS
  bench->Args({256, 0});
  for (int64_t rows : {10000, 65536}) {
    bench->Args({rows, 0})->Args({rows, 10});
  }
#else
  bench->Args({10000, NullPercent});
#endif
}

static void CastArray(benchmark::State& state, const CastExamples& examples) {
  const int64_t rows = state.range(0);
  const int64_t null_percent = state.range(1);
  const bool encoded = examples.input_type->id() == Type::DICTIONARY;
  auto value_type = encoded ? utf8() : examples.input_type;
  auto values = ArrayFromJSON(value_type, examples.inputs);
  auto answers = ArrayFromJSON(examples.output_type, examples.expected);
  ARROW_CHECK_EQ(values->length(), answers->length());

  auto input_builder = MakeBuilder(encoded ? int32() : value_type).ValueOrDie();
  auto expected_builder = MakeBuilder(examples.output_type).ValueOrDie();
  std::vector<std::shared_ptr<Scalar>> input_scalars, expected_scalars;
  for (int64_t i = 0; i < values->length(); ++i) {
    input_scalars.push_back(encoded ? MakeScalar(static_cast<int32_t>(i))
                                    : values->GetScalar(i).ValueOrDie());
    expected_scalars.push_back(answers->GetScalar(i).ValueOrDie());
  }
  std::mt19937 rng(kSeed);
  for (int64_t i = 0; i < rows; ++i) {
    const auto index = rng() % input_scalars.size();
    if ((i * 37) % 100 < null_percent) {
      ABORT_NOT_OK(input_builder->AppendNull());
      ABORT_NOT_OK(expected_builder->AppendNull());
    } else {
      ABORT_NOT_OK(input_builder->AppendScalar(*input_scalars[index]));
      ABORT_NOT_OK(expected_builder->AppendScalar(*expected_scalars[index]));
    }
  }
  auto input = input_builder->Finish().ValueOrDie();
  if (encoded) {
    input = DictionaryArray::FromArrays(examples.input_type, input, values).ValueOrDie();
  }
  auto expected = expected_builder->Finish().ValueOrDie();
  ABORT_NOT_OK(input->ValidateFull());
  const auto options = CastOptions::Safe();
  {
    auto output = Cast(*input, examples.output_type, options).ValueOrDie();
    ABORT_NOT_OK(output->ValidateFull());
    ARROW_CHECK(output->Equals(*expected));
  }

  for (auto _ : state) {
    auto output = Cast(*input, examples.output_type, options).ValueOrDie();
    benchmark::DoNotOptimize(output.get());
  }
  state.SetItemsProcessed(rows * state.iterations());
}

constexpr char kShortText[] = R"(["0","1","7","9","10","31","64","96"])";
constexpr char kShortValues[] = "[0,1,7,9,10,31,64,96]";
constexpr char kWideText[] =
    R"(["1000000000000000001","-1982451653123456789","9223372036854775807","-9223372036854775808"])";
constexpr char kWideValues[] =
    "[1000000000000000001,-1982451653123456789,9223372036854775807,-9223372036854775808]";
constexpr char kIntValues[] = "[0,-1,42,987654,-2147483648,2147483647]";
constexpr char kIntText[] = R"(["0","-1","42","987654","-2147483648","2147483647"])";
constexpr char kDecimalText[] = R"(["0.00","-1.25","37.50","1024.75"])";

BENCHMARK_CAPTURE(CastArray, Utf8ToDoubleDate8,
                  CastExamples{utf8(), float64(),
                               R"(["20260101","20260109","20260117","20260128"])",
                               "[20260101,20260109,20260117,20260128]"})
    ->Apply(CastArrayArgs<0>);
BENCHMARK_CAPTURE(CastArray, DictionaryUtf8ToHalfShort,
                  CastExamples{dictionary(int32(), utf8()), float16(), kShortText,
                               kShortValues})
    ->Apply(CastArrayArgs<0>);
BENCHMARK_CAPTURE(CastArray, Utf8ToInt32Flag,
                  CastExamples{utf8(), int32(), R"(["0","1"])", "[0,1]"})
    ->Apply(CastArrayArgs<0>);
BENCHMARK_CAPTURE(CastArray, Utf8ToInt64Signed19,
                  CastExamples{utf8(), int64(), kWideText, kWideValues})
    ->Apply(CastArrayArgs<0>);
BENCHMARK_CAPTURE(CastArray, Decimal128ToFloat,
                  CastExamples{decimal128(20, 2), float32(), kDecimalText,
                               "[0,-1.25,37.5,1024.75]"})
    ->Apply(CastArrayArgs<10>);
BENCHMARK_CAPTURE(CastArray, Int32ToUtf8,
                  CastExamples{int32(), utf8(), kIntValues, kIntText})
    ->Apply(CastArrayArgs<0>);
BENCHMARK_CAPTURE(CastArray, Decimal128ToUtf8,
                  CastExamples{decimal128(20, 2), utf8(), kDecimalText, kDecimalText})
    ->Apply(CastArrayArgs<0>);
BENCHMARK_CAPTURE(
    CastArray, TimestampMsToUtf8,
    CastExamples{
        timestamp(TimeUnit::MILLI), utf8(), "[0,-1,951825600123]",
        R"(["1970-01-01 00:00:00.000","1969-12-31 23:59:59.999","2000-02-29 12:00:00.123"])"})
    ->Apply(CastArrayArgs<0>);

#ifdef ARROW_BUILD_DETAILED_BENCHMARKS
constexpr char kUsWholeValues[] = "[0,1000000,3723000000,86399000000]";
constexpr char kUsWholeText[] =
    R"(["00:00:00.000000","00:00:01.000000","01:02:03.000000","23:59:59.000000"])";

BENCHMARK_CAPTURE(CastArray, Utf8ToFloatShort,
                  CastExamples{utf8(), float32(), kShortText, kShortValues})
    ->Apply(CastArrayArgs<0>);
BENCHMARK_CAPTURE(CastArray, Utf8ToHalfShort,
                  CastExamples{utf8(), float16(), kShortText, kShortValues})
    ->Apply(CastArrayArgs<0>);
BENCHMARK_CAPTURE(CastArray, Utf8ToBoolFlag,
                  CastExamples{utf8(), boolean(), R"(["0","1"])", "[false,true]"})
    ->Apply(CastArrayArgs<0>);
BENCHMARK_CAPTURE(CastArray, Utf8ToInt32Short,
                  CastExamples{utf8(), int32(), kShortText, kShortValues})
    ->Apply(CastArrayArgs<0>);
BENCHMARK_CAPTURE(CastArray, Utf8ToInt64Short,
                  CastExamples{utf8(), int64(), kShortText, kShortValues})
    ->Apply(CastArrayArgs<0>);
BENCHMARK_CAPTURE(CastArray, Decimal256ToDecimal128,
                  CastExamples{decimal256(48, 4), decimal128(24, 4),
                               R"(["0.0000","-123.4567","99999999999999999999.1234"])",
                               R"(["0.0000","-123.4567","99999999999999999999.1234"])"})
    ->Apply(CastArrayArgs<0>);
BENCHMARK_CAPTURE(CastArray, DurationNsToUtf8,
                  CastExamples{duration(TimeUnit::NANO), utf8(), kWideValues, kWideText})
    ->Apply(CastArrayArgs<0>);
BENCHMARK_CAPTURE(
    CastArray, Utf8ToTimestampMs,
    CastExamples{utf8(), timestamp(TimeUnit::MILLI),
                 R"(["1970-01-01T00:00:00","1969-12-31T23:59:59","2000-02-29T12:00:00"])",
                 "[0,-1000,951825600000]"})
    ->Apply(CastArrayArgs<0>);
BENCHMARK_CAPTURE(CastArray, Time64UsToLargeUtf8Whole,
                  CastExamples{time64(TimeUnit::MICRO), large_utf8(), kUsWholeValues,
                               kUsWholeText})
    ->Apply(CastArrayArgs<0>);
BENCHMARK_CAPTURE(CastArray, Time64UsToUtf8Whole,
                  CastExamples{time64(TimeUnit::MICRO), utf8(), kUsWholeValues,
                               kUsWholeText})
    ->Apply(CastArrayArgs<0>);
BENCHMARK_CAPTURE(CastArray, Time64UsToLargeUtf8Fractional,
                  CastExamples{
                      time64(TimeUnit::MICRO), large_utf8(), "[1,1234567,86399999999]",
                      R"(["00:00:00.000001","00:00:01.234567","23:59:59.999999"])"})
    ->Apply(CastArrayArgs<0>);
BENCHMARK_CAPTURE(CastArray, Time32MsToUtf8Fractional,
                  CastExamples{time32(TimeUnit::MILLI), utf8(), "[1,1234,86399999]",
                               R"(["00:00:00.001","00:00:01.234","23:59:59.999"])"})
    ->Apply(CastArrayArgs<0>);
#endif  // ARROW_BUILD_DETAILED_BENCHMARKS

}  // namespace compute
}  // namespace arrow
