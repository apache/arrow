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

#ifndef M_PI
#  define M_PI 3.14159265358979323846
#endif

#include "gandiva/projector.h"

#include <gtest/gtest.h>

#include <cmath>
#include <string>

#include "arrow/memory_pool.h"
#include "gandiva/function_registry.h"
#include "gandiva/literal_holder.h"
#include "gandiva/node.h"
#include "gandiva/tests/test_util.h"
#include "gandiva/tree_expr_builder.h"

namespace gandiva {

using arrow::boolean;
using arrow::float32;
using arrow::int32;
using arrow::int64;

namespace {

int CountOccurrences(const std::string& text, const std::string& needle) {
  int count = 0;
  std::string::size_type pos = 0;
  while ((pos = text.find(needle, pos)) != std::string::npos) {
    ++count;
    pos += needle.size();
  }
  return count;
}

std::string ExtractFunctionIR(const std::string& ir, const std::string& function_name) {
  const auto name_pos = ir.find("@" + function_name + "(");
  if (name_pos == std::string::npos) {
    return "";
  }
  const auto function_start = ir.rfind("\ndefine ", name_pos);
  const auto start = function_start == std::string::npos ? 0 : function_start + 1;
  const auto function_end = ir.find("\n}\n", name_pos);
  if (function_end == std::string::npos) {
    return ir.substr(start);
  }
  return ir.substr(start, function_end + 3 - start);
}

void ExpectProjectorOutput(const std::shared_ptr<Projector>& projector,
                           const SchemaPtr& schema, const arrow::ArrayVector& inputs,
                           const ArrayPtr& expected, arrow::MemoryPool* pool) {
  ASSERT_FALSE(inputs.empty());
  auto batch = arrow::RecordBatch::Make(schema, inputs[0]->length(), inputs);
  arrow::ArrayVector outputs;
  ASSERT_OK(projector->Evaluate(*batch, pool, &outputs));
  ASSERT_EQ(1, outputs.size());
  EXPECT_ARROW_ARRAY_EQUALS(expected, outputs[0]);
}

}  // namespace

class TestProjector : public ::testing::Test {
 public:
  void SetUp() {
    pool_ = arrow::default_memory_pool();
    // Setup arrow log severity threshold to debug level.
    arrow::util::ArrowLog::StartArrowLog("", arrow::util::ArrowLogLevel::ARROW_DEBUG);
  }

 protected:
  arrow::MemoryPool* pool_;
};

TEST_F(TestProjector, TestProjectCache) {
  // schema for input fields
  auto field0 = field("f0", int32());
  auto field1 = field("f2", int32());
  auto schema = arrow::schema({field0, field1});

  // output fields
  auto field_sum = field("add", int32());
  auto field_sub = field("subtract", int32());

  // Build expression
  auto sum_expr = TreeExprBuilder::MakeExpression("add", {field0, field1}, field_sum);
  auto sub_expr =
      TreeExprBuilder::MakeExpression("subtract", {field0, field1}, field_sub);

  auto configuration = TestConfiguration();

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {sum_expr, sub_expr}, configuration, &projector);
  ASSERT_OK(status);
  EXPECT_FALSE(projector->GetBuiltFromCache());

  // everything is same, should return the same projector.
  auto schema_same = arrow::schema({field0, field1});
  std::shared_ptr<Projector> cached_projector;
  status = Projector::Make(schema_same, {sum_expr, sub_expr}, configuration,
                           &cached_projector);
  ASSERT_OK(status);
  EXPECT_TRUE(cached_projector->GetBuiltFromCache());

  // schema is different should return a new projector.
  auto field2 = field("f2", int32());
  auto different_schema = arrow::schema({field0, field1, field2});
  std::shared_ptr<Projector> should_be_new_projector;
  status = Projector::Make(different_schema, {sum_expr, sub_expr}, configuration,
                           &should_be_new_projector);
  ASSERT_OK(status);
  EXPECT_FALSE(should_be_new_projector->GetBuiltFromCache());

  // expression list is different should return a new projector.
  std::shared_ptr<Projector> should_be_new_projector1;
  status = Projector::Make(schema, {sum_expr}, configuration, &should_be_new_projector1);
  ASSERT_OK(status);
  EXPECT_FALSE(should_be_new_projector1->GetBuiltFromCache());

  // another instance of the same configuration, should return the same projector.
  status = Projector::Make(schema, {sum_expr, sub_expr}, TestConfiguration(),
                           &cached_projector);
  ASSERT_OK(status);
  EXPECT_TRUE(cached_projector->GetBuiltFromCache());
}

TEST_F(TestProjector, TestProjectCacheFieldNames) {
  // schema for input fields
  auto field0 = field("f0", int32());
  auto field1 = field("f1", int32());
  auto field2 = field("f2", int32());
  auto schema = arrow::schema({field0, field1, field2});

  // output fields
  auto sum_01 = field("sum_01", int32());
  auto sum_12 = field("sum_12", int32());

  auto sum_expr_01 = TreeExprBuilder::MakeExpression("add", {field0, field1}, sum_01);
  std::shared_ptr<Projector> projector_01;
  auto status =
      Projector::Make(schema, {sum_expr_01}, TestConfiguration(), &projector_01);
  EXPECT_TRUE(status.ok());

  auto sum_expr_12 = TreeExprBuilder::MakeExpression("add", {field1, field2}, sum_12);
  std::shared_ptr<Projector> projector_12;
  status = Projector::Make(schema, {sum_expr_12}, TestConfiguration(), &projector_12);
  EXPECT_TRUE(status.ok());

  // add(f0, f1) != add(f1, f2)
  EXPECT_TRUE(projector_01.get() != projector_12.get());
}

TEST_F(TestProjector, TestProjectCacheDouble) {
  auto schema = arrow::schema({});
  auto res = field("result", arrow::float64());

  double d0 = 1.23456788912345677E18;
  double d1 = 1.23456789012345677E18;

  auto literal0 = TreeExprBuilder::MakeLiteral(d0);
  auto expr0 = TreeExprBuilder::MakeExpression(literal0, res);
  auto configuration = TestConfiguration();

  std::shared_ptr<Projector> projector0;
  auto status = Projector::Make(schema, {expr0}, configuration, &projector0);
  EXPECT_TRUE(status.ok()) << status.message();

  auto literal1 = TreeExprBuilder::MakeLiteral(d1);
  auto expr1 = TreeExprBuilder::MakeExpression(literal1, res);
  std::shared_ptr<Projector> projector1;
  status = Projector::Make(schema, {expr1}, configuration, &projector1);
  EXPECT_TRUE(status.ok()) << status.message();

  EXPECT_TRUE(projector0.get() != projector1.get());
}

TEST_F(TestProjector, TestProjectCacheFloat) {
  auto schema = arrow::schema({});
  auto res = field("result", arrow::float32());

  float f0 = static_cast<float>(12345678891.000000);
  float f1 = f0 - 1000;

  auto literal0 = TreeExprBuilder::MakeLiteral(f0);
  auto expr0 = TreeExprBuilder::MakeExpression(literal0, res);
  std::shared_ptr<Projector> projector0;
  auto status = Projector::Make(schema, {expr0}, TestConfiguration(), &projector0);
  EXPECT_TRUE(status.ok()) << status.message();

  auto literal1 = TreeExprBuilder::MakeLiteral(f1);
  auto expr1 = TreeExprBuilder::MakeExpression(literal1, res);
  std::shared_ptr<Projector> projector1;
  status = Projector::Make(schema, {expr1}, TestConfiguration(), &projector1);
  EXPECT_TRUE(status.ok()) << status.message();

  EXPECT_TRUE(projector0.get() != projector1.get());
}

TEST_F(TestProjector, TestProjectCacheLiteral) {
  auto schema = arrow::schema({});
  auto res = field("result", arrow::decimal128(38, 5));

  DecimalScalar128 d0("12345678", 38, 5);
  DecimalScalar128 d1("98756432", 38, 5);

  auto literal0 = TreeExprBuilder::MakeDecimalLiteral(d0);
  auto expr0 = TreeExprBuilder::MakeExpression(literal0, res);
  std::shared_ptr<Projector> projector0;
  ASSERT_OK(Projector::Make(schema, {expr0}, TestConfiguration(), &projector0));

  auto literal1 = TreeExprBuilder::MakeDecimalLiteral(d1);
  auto expr1 = TreeExprBuilder::MakeExpression(literal1, res);
  std::shared_ptr<Projector> projector1;
  ASSERT_OK(Projector::Make(schema, {expr1}, TestConfiguration(), &projector1));

  EXPECT_NE(projector0.get(), projector1.get());
}

TEST_F(TestProjector, TestProjectCacheDecimalCast) {
  auto field_float64 = field("float64", arrow::float64());
  auto schema = arrow::schema({field_float64});

  auto res_31_13 = field("result", arrow::decimal128(31, 13));
  auto expr0 = TreeExprBuilder::MakeExpression("castDECIMAL", {field_float64}, res_31_13);
  std::shared_ptr<Projector> projector0;
  ASSERT_OK(Projector::Make(schema, {expr0}, TestConfiguration(), &projector0));
  EXPECT_FALSE(projector0->GetBuiltFromCache());

  // if the output scale is different, the cache can't be used.
  auto res_31_14 = field("result", arrow::decimal128(31, 14));
  auto expr1 = TreeExprBuilder::MakeExpression("castDECIMAL", {field_float64}, res_31_14);
  std::shared_ptr<Projector> projector1;
  ASSERT_OK(Projector::Make(schema, {expr1}, TestConfiguration(), &projector1));
  EXPECT_FALSE(projector1->GetBuiltFromCache());

  // if the output scale/precision are same, should get a cache hit.
  auto res_31_13_alt = field("result", arrow::decimal128(31, 13));
  auto expr2 =
      TreeExprBuilder::MakeExpression("castDECIMAL", {field_float64}, res_31_13_alt);
  std::shared_ptr<Projector> projector2;
  ASSERT_OK(Projector::Make(schema, {expr2}, TestConfiguration(), &projector2));
  EXPECT_TRUE(projector2->GetBuiltFromCache());
}

TEST_F(TestProjector, TestFactorial) {
  // schema for input fields
  auto field0 = field("f0", arrow::int64());
  auto schema = arrow::schema({field0});

  // output fields
  auto field_fac = field("fact", arrow::int64());

  // Build expression
  auto fac_expr = TreeExprBuilder::MakeExpression("factorial", {field0}, field_fac);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {fac_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 4;
  auto array0 = MakeArrowArrayInt64({1, 2, 3, 4}, {true, true, true, true});
  // expected output
  auto exp_fac = MakeArrowArrayInt64({1, 2, 6, 24}, {true, true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_fac, outputs.at(0));
}

TEST_F(TestProjector, TestIntSumSub) {
  // schema for input fields
  auto field0 = field("f0", int32());
  auto field1 = field("f2", int32());
  auto schema = arrow::schema({field0, field1});

  // output fields
  auto field_sum = field("add", int32());
  auto field_sub = field("subtract", int32());

  // Build expression
  auto sum_expr = TreeExprBuilder::MakeExpression("add", {field0, field1}, field_sum);
  auto sub_expr =
      TreeExprBuilder::MakeExpression("subtract", {field0, field1}, field_sub);

  std::shared_ptr<Projector> projector;
  auto status =
      Projector::Make(schema, {sum_expr, sub_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 4;
  auto array0 = MakeArrowArrayInt32({1, 2, 3, 4}, {true, true, true, false});
  auto array1 = MakeArrowArrayInt32({11, 13, 15, 17}, {true, true, false, true});
  // expected output
  auto exp_sum = MakeArrowArrayInt32({12, 15, 0, 0}, {true, true, false, false});
  auto exp_sub = MakeArrowArrayInt32({-10, -11, 0, 0}, {true, true, false, false});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_sum, outputs.at(0));
  EXPECT_ARROW_ARRAY_EQUALS(exp_sub, outputs.at(1));
}

template <typename TYPE, typename C_TYPE>
static void TestArithmeticOpsForType(arrow::MemoryPool* pool) {
  auto atype = arrow::TypeTraits<TYPE>::type_singleton();

  // schema for input fields
  auto field0 = field("f0", atype);
  auto field1 = field("f1", atype);
  auto schema = arrow::schema({field0, field1});

  // output fields
  auto field_sum = field("add", atype);
  auto field_sub = field("subtract", atype);
  auto field_mul = field("multiply", atype);
  auto field_div = field("divide", atype);
  auto field_eq = field("equal", arrow::boolean());
  auto field_lt = field("less_than", arrow::boolean());

  // Build expression
  auto sum_expr = TreeExprBuilder::MakeExpression("add", {field0, field1}, field_sum);
  auto sub_expr =
      TreeExprBuilder::MakeExpression("subtract", {field0, field1}, field_sub);
  auto mul_expr =
      TreeExprBuilder::MakeExpression("multiply", {field0, field1}, field_mul);
  auto div_expr = TreeExprBuilder::MakeExpression("divide", {field0, field1}, field_div);
  auto eq_expr = TreeExprBuilder::MakeExpression("equal", {field0, field1}, field_eq);
  auto lt_expr = TreeExprBuilder::MakeExpression("less_than", {field0, field1}, field_lt);

  std::shared_ptr<Projector> projector;
  auto status =
      Projector::Make(schema, {sum_expr, sub_expr, mul_expr, div_expr, eq_expr, lt_expr},
                      TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 12;
  std::vector<C_TYPE> input0 = {1, 2, 53, 84, 5, 15, 0, 1, 52, 83, 4, 120};
  std::vector<C_TYPE> input1 = {10, 15, 23, 84, 4, 51, 68, 9, 16, 18, 19, 37};
  std::vector<bool> validity = {true, true, true, true, true, true,
                                true, true, true, true, true, true};

  auto array0 = MakeArrowArray<TYPE, C_TYPE>(input0, validity);
  auto array1 = MakeArrowArray<TYPE, C_TYPE>(input1, validity);

  // expected output
  std::vector<C_TYPE> sum;
  std::vector<C_TYPE> sub;
  std::vector<C_TYPE> mul;
  std::vector<C_TYPE> div;
  std::vector<bool> eq;
  std::vector<bool> lt;
  for (int i = 0; i < num_records; i++) {
    sum.push_back(static_cast<C_TYPE>(input0[i] + input1[i]));
    sub.push_back(static_cast<C_TYPE>(input0[i] - input1[i]));
    mul.push_back(static_cast<C_TYPE>(input0[i] * input1[i]));
    div.push_back(static_cast<C_TYPE>(input0[i] / input1[i]));
    eq.push_back(input0[i] == input1[i]);
    lt.push_back(input0[i] < input1[i]);
  }
  auto exp_sum = MakeArrowArray<TYPE, C_TYPE>(sum, validity);
  auto exp_sub = MakeArrowArray<TYPE, C_TYPE>(sub, validity);
  auto exp_mul = MakeArrowArray<TYPE, C_TYPE>(mul, validity);
  auto exp_div = MakeArrowArray<TYPE, C_TYPE>(div, validity);
  auto exp_eq = MakeArrowArray<arrow::BooleanType, bool>(eq, validity);
  auto exp_lt = MakeArrowArray<arrow::BooleanType, bool>(lt, validity);

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool, &outputs);
  EXPECT_TRUE(status.ok());

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_sum, outputs.at(0));
  EXPECT_ARROW_ARRAY_EQUALS(exp_sub, outputs.at(1));
  EXPECT_ARROW_ARRAY_EQUALS(exp_mul, outputs.at(2));
  EXPECT_ARROW_ARRAY_EQUALS(exp_div, outputs.at(3));
  EXPECT_ARROW_ARRAY_EQUALS(exp_eq, outputs.at(4));
  EXPECT_ARROW_ARRAY_EQUALS(exp_lt, outputs.at(5));
}

TEST_F(TestProjector, TestAllIntTypes) {
  TestArithmeticOpsForType<arrow::UInt8Type, uint8_t>(pool_);
  TestArithmeticOpsForType<arrow::UInt16Type, uint16_t>(pool_);
  TestArithmeticOpsForType<arrow::UInt32Type, uint32_t>(pool_);
  TestArithmeticOpsForType<arrow::UInt64Type, uint64_t>(pool_);
  TestArithmeticOpsForType<arrow::Int8Type, int8_t>(pool_);
  TestArithmeticOpsForType<arrow::Int16Type, int16_t>(pool_);
  TestArithmeticOpsForType<arrow::Int32Type, int32_t>(pool_);
  TestArithmeticOpsForType<arrow::Int64Type, int64_t>(pool_);
}

TEST_F(TestProjector, TestCommonSubexpressionEliminationIR) {
  auto field0 = arrow::field("cse_f0", arrow::int32());
  auto field1 = arrow::field("cse_f1", arrow::int32());
  auto schema = arrow::schema({field0, field1});

  auto left_sum = TreeExprBuilder::MakeFunction(
      "add", {TreeExprBuilder::MakeField(field0), TreeExprBuilder::MakeField(field1)},
      arrow::int32());
  auto right_sum = TreeExprBuilder::MakeFunction(
      "add", {TreeExprBuilder::MakeField(field0), TreeExprBuilder::MakeField(field1)},
      arrow::int32());
  auto square =
      TreeExprBuilder::MakeFunction("multiply", {left_sum, right_sum}, arrow::int32());
  auto expr =
      TreeExprBuilder::MakeExpression(square, arrow::field("cse_out", arrow::int32()));

  auto configuration = std::make_shared<Configuration>(
      true, gandiva::default_function_registry(), /*dump_ir=*/true);
  std::shared_ptr<Projector> projector;
  ASSERT_OK(Projector::Make(schema, {expr}, configuration, &projector));

  ASSERT_OK_AND_ASSIGN(auto unoptimized_ir, projector->DumpUnoptimizedIR());
  const auto unoptimized_expr_ir = ExtractFunctionIR(unoptimized_ir, "expr_0_0");
  ASSERT_FALSE(unoptimized_expr_ir.empty());

  EXPECT_EQ(1, CountOccurrences(unoptimized_expr_ir, "call i32 @add_int32_int32"));
  EXPECT_EQ(1, CountOccurrences(unoptimized_expr_ir, "call i32 @multiply_int32_int32"));

  auto input0 = MakeArrowArrayInt32({1, 2, 3, 4}, {true, true, false, true});
  auto input1 = MakeArrowArrayInt32({10, -2, 3, 5}, {true, true, true, false});
  auto expected = MakeArrowArrayInt32({121, 0, 0, 0}, {true, true, false, false});
  ExpectProjectorOutput(projector, schema, {input0, input1}, expected, pool_);
}

TEST_F(TestProjector, TestUnoptimizedIRUnavailableForCachedProjector) {
  auto field0 = arrow::field("cached_ir_f0", arrow::int32());
  auto field1 = arrow::field("cached_ir_f1", arrow::int32());
  auto schema = arrow::schema({field0, field1});
  auto expr = TreeExprBuilder::MakeExpression(
      "add", {field0, field1}, arrow::field("cached_ir_out", arrow::int32()));
  auto configuration = std::make_shared<Configuration>(
      true, gandiva::default_function_registry(), /*dump_ir=*/true);

  std::shared_ptr<Projector> projector;
  ASSERT_OK(Projector::Make(schema, {expr}, configuration, &projector));
  ASSERT_FALSE(projector->GetBuiltFromCache());
  ASSERT_OK_AND_ASSIGN(auto unoptimized_ir, projector->DumpUnoptimizedIR());
  ASSERT_FALSE(unoptimized_ir.empty());

  std::shared_ptr<Projector> cached_projector;
  ASSERT_OK(Projector::Make(schema, {expr}, configuration, &cached_projector));
  ASSERT_TRUE(cached_projector->GetBuiltFromCache());
  ASSERT_RAISES_WITH_MESSAGE(
      Invalid, "Invalid: Unoptimized IR was not captured when this projector was built",
      cached_projector->DumpUnoptimizedIR());
}

TEST_F(TestProjector, TestUnoptimizedIRAvailabilityUsesCapturedState) {
  auto field0 = arrow::field("mutable_config_f0", arrow::int32());
  auto schema = arrow::schema({field0});
  auto expr =
      TreeExprBuilder::MakeExpression(TreeExprBuilder::MakeField(field0),
                                      arrow::field("mutable_config_out", arrow::int32()));
  auto configuration = std::make_shared<Configuration>(
      true, gandiva::default_function_registry(), /*dump_ir=*/false);

  std::shared_ptr<Projector> projector;
  ASSERT_OK(Projector::Make(schema, {expr}, configuration, &projector));
  configuration->set_dump_ir(true);

  ASSERT_RAISES_WITH_MESSAGE(
      Invalid, "Invalid: Unoptimized IR was not captured when this projector was built",
      projector->DumpUnoptimizedIR());
}

TEST_F(TestProjector, TestNestedCommonSubexpressionEliminationIR) {
  auto field0 = arrow::field("nested_cse_f0", arrow::int32());
  auto field1 = arrow::field("nested_cse_f1", arrow::int32());
  auto schema = arrow::schema({field0, field1});

  auto make_sum = [&]() {
    return TreeExprBuilder::MakeFunction(
        "add", {TreeExprBuilder::MakeField(field0), TreeExprBuilder::MakeField(field1)},
        arrow::int32());
  };
  auto make_square = [&]() {
    return TreeExprBuilder::MakeFunction("multiply", {make_sum(), make_sum()},
                                         arrow::int32());
  };
  auto nested = TreeExprBuilder::MakeFunction("add", {make_square(), make_square()},
                                              arrow::int32());
  auto expr = TreeExprBuilder::MakeExpression(
      nested, arrow::field("nested_cse_out", arrow::int32()));

  auto configuration = std::make_shared<Configuration>(
      true, gandiva::default_function_registry(), /*dump_ir=*/true);
  std::shared_ptr<Projector> projector;
  ASSERT_OK(Projector::Make(schema, {expr}, configuration, &projector));

  ASSERT_OK_AND_ASSIGN(auto unoptimized_ir, projector->DumpUnoptimizedIR());
  const auto unoptimized_expr_ir = ExtractFunctionIR(unoptimized_ir, "expr_0_0");
  ASSERT_FALSE(unoptimized_expr_ir.empty());

  EXPECT_EQ(2, CountOccurrences(unoptimized_expr_ir, "call i32 @add_int32_int32"));
  EXPECT_EQ(1, CountOccurrences(unoptimized_expr_ir, "call i32 @multiply_int32_int32"));

  auto input0 = MakeArrowArrayInt32({1, 2, 3, 4}, {true, true, false, true});
  auto input1 = MakeArrowArrayInt32({10, -2, 3, 5}, {true, true, true, false});
  auto expected = MakeArrowArrayInt32({242, 0, 0, 0}, {true, true, false, false});
  ExpectProjectorOutput(projector, schema, {input0, input1}, expected, pool_);
}

TEST_F(TestProjector, TestCommonSubexpressionEliminationForVarLenInput) {
  auto value = arrow::field("varlen_cse_value", arrow::utf8());
  auto schema = arrow::schema({value});

  auto make_length = [&] {
    return TreeExprBuilder::MakeFunction(
        "octet_length", {TreeExprBuilder::MakeField(value)}, arrow::int32());
  };
  auto root = TreeExprBuilder::MakeFunction("add", {make_length(), make_length()},
                                            arrow::int32());
  auto expr = TreeExprBuilder::MakeExpression(
      root, arrow::field("varlen_cse_out", arrow::int32()));

  auto configuration = std::make_shared<Configuration>(
      true, gandiva::default_function_registry(), /*dump_ir=*/true);
  std::shared_ptr<Projector> projector;
  ASSERT_OK(Projector::Make(schema, {expr}, configuration, &projector));

  ASSERT_OK_AND_ASSIGN(auto unoptimized_ir, projector->DumpUnoptimizedIR());
  const auto unoptimized_expr_ir = ExtractFunctionIR(unoptimized_ir, "expr_0_0");
  ASSERT_FALSE(unoptimized_expr_ir.empty());
  EXPECT_EQ(1, CountOccurrences(unoptimized_expr_ir, "call i32 @octet_length_utf8"));

  auto values =
      MakeArrowArrayUtf8({"", "abc", "路学", "ignored"}, {true, true, true, false});
  auto expected = MakeArrowArrayInt32({0, 6, 12, 0}, {true, true, true, false});
  ExpectProjectorOutput(projector, schema, {values}, expected, pool_);
}

TEST_F(TestProjector, TestCommonSubexpressionEliminationForNullNeverFunction) {
  auto value = arrow::field("null_never_cse_value", arrow::utf8());
  auto schema = arrow::schema({value});

  auto make_is_null = [&] {
    return TreeExprBuilder::MakeFunction("isnull", {TreeExprBuilder::MakeField(value)},
                                         arrow::boolean());
  };
  auto root = TreeExprBuilder::MakeFunction("equal", {make_is_null(), make_is_null()},
                                            arrow::boolean());
  auto expr = TreeExprBuilder::MakeExpression(
      root, arrow::field("null_never_cse_out", arrow::boolean()));

  auto configuration = std::make_shared<Configuration>(
      true, gandiva::default_function_registry(), /*dump_ir=*/true);
  std::shared_ptr<Projector> projector;
  ASSERT_OK(Projector::Make(schema, {expr}, configuration, &projector));

  ASSERT_OK_AND_ASSIGN(auto unoptimized_ir, projector->DumpUnoptimizedIR());
  const auto unoptimized_expr_ir = ExtractFunctionIR(unoptimized_ir, "expr_0_0");
  ASSERT_FALSE(unoptimized_expr_ir.empty());
  EXPECT_EQ(1, CountOccurrences(unoptimized_expr_ir, "call i1 @isnull_utf8"));

  auto values = MakeArrowArrayUtf8({"present", "ignored", "", "also present"},
                                   {true, false, true, true});
  auto expected = MakeArrowArrayBool({true, true, true, true});
  ExpectProjectorOutput(projector, schema, {values}, expected, pool_);
}

TEST_F(TestProjector, TestCommonSubexpressionEliminationAcrossMultipleOutputs) {
  auto left = arrow::field("multi_output_cse_left", arrow::int32());
  auto right = arrow::field("multi_output_cse_right", arrow::int32());
  auto schema = arrow::schema({left, right});

  auto make_sum = [&] {
    return TreeExprBuilder::MakeFunction(
        "add", {TreeExprBuilder::MakeField(left), TreeExprBuilder::MakeField(right)},
        arrow::int32());
  };
  auto first = TreeExprBuilder::MakeExpression(
      make_sum(), arrow::field("multi_output_cse_first", arrow::int32()));
  auto second = TreeExprBuilder::MakeExpression(
      make_sum(), arrow::field("multi_output_cse_second", arrow::int32()));

  auto configuration = std::make_shared<Configuration>(
      true, gandiva::default_function_registry(), /*dump_ir=*/true);
  std::shared_ptr<Projector> projector;
  ASSERT_OK(Projector::Make(schema, {first, second}, configuration, &projector));

  ASSERT_OK_AND_ASSIGN(auto unoptimized_ir, projector->DumpUnoptimizedIR());
  const auto first_expr_ir = ExtractFunctionIR(unoptimized_ir, "expr_0_0");
  const auto second_expr_ir = ExtractFunctionIR(unoptimized_ir, "expr_1_0");
  ASSERT_FALSE(first_expr_ir.empty());
  ASSERT_FALSE(second_expr_ir.empty());
  EXPECT_EQ(1, CountOccurrences(first_expr_ir, "call i32 @add_int32_int32"));
  EXPECT_EQ(1, CountOccurrences(second_expr_ir, "call i32 @add_int32_int32"));

  auto left_values = MakeArrowArrayInt32({1, 2, 3}, {true, true, false});
  auto right_values = MakeArrowArrayInt32({10, 20, 30});
  auto expected = MakeArrowArrayInt32({11, 22, 0}, {true, true, false});
  auto batch = arrow::RecordBatch::Make(schema, 3, {left_values, right_values});
  arrow::ArrayVector outputs;
  ASSERT_OK(projector->Evaluate(*batch, pool_, &outputs));
  ASSERT_EQ(2, outputs.size());
  EXPECT_ARROW_ARRAY_EQUALS(expected, outputs[0]);
  EXPECT_ARROW_ARRAY_EQUALS(expected, outputs[1]);
}

TEST_F(TestProjector, TestCommonSubexpressionNotReusedAcrossIfBranches) {
  auto condition_field = arrow::field("branch_cse_cond", arrow::boolean());
  auto left = arrow::field("branch_cse_left", arrow::int32());
  auto right = arrow::field("branch_cse_right", arrow::int32());
  auto schema = arrow::schema({condition_field, left, right});

  auto make_sum = [&] {
    return TreeExprBuilder::MakeFunction(
        "add", {TreeExprBuilder::MakeField(left), TreeExprBuilder::MakeField(right)},
        arrow::int32());
  };
  auto else_node = TreeExprBuilder::MakeFunction(
      "multiply", {make_sum(), TreeExprBuilder::MakeLiteral(int32_t{2})}, arrow::int32());
  auto if_node = TreeExprBuilder::MakeIf(TreeExprBuilder::MakeField(condition_field),
                                         make_sum(), else_node, arrow::int32());
  auto expr = TreeExprBuilder::MakeExpression(
      if_node, arrow::field("branch_cse_out", arrow::int32()));

  auto configuration = std::make_shared<Configuration>(
      true, gandiva::default_function_registry(), /*dump_ir=*/true);
  std::shared_ptr<Projector> projector;
  ASSERT_OK(Projector::Make(schema, {expr}, configuration, &projector));

  ASSERT_OK_AND_ASSIGN(auto unoptimized_ir, projector->DumpUnoptimizedIR());
  const auto unoptimized_expr_ir = ExtractFunctionIR(unoptimized_ir, "expr_0_0");
  ASSERT_FALSE(unoptimized_expr_ir.empty());
  EXPECT_EQ(2, CountOccurrences(unoptimized_expr_ir, "call i32 @add_int32_int32"));

  auto conditions = MakeArrowArrayBool({true, false, true, false});
  auto left_values = MakeArrowArrayInt32({1, 2, 3, 4});
  auto right_values = MakeArrowArrayInt32({10, 20, 30, 40});
  auto expected = MakeArrowArrayInt32({11, 44, 33, 88});
  ExpectProjectorOutput(projector, schema, {conditions, left_values, right_values},
                        expected, pool_);
}

TEST_F(TestProjector, TestCommonSubexpressionRebuiltAfterIfMerge) {
  auto condition = arrow::field("merge_cse_condition", arrow::boolean());
  auto left = arrow::field("merge_cse_left", arrow::int32());
  auto right = arrow::field("merge_cse_right", arrow::int32());
  auto schema = arrow::schema({condition, left, right});

  auto make_sum = [&] {
    return TreeExprBuilder::MakeFunction(
        "add", {TreeExprBuilder::MakeField(left), TreeExprBuilder::MakeField(right)},
        arrow::int32());
  };
  auto else_value = TreeExprBuilder::MakeFunction(
      "add", {make_sum(), TreeExprBuilder::MakeLiteral(int32_t{1})}, arrow::int32());
  auto conditional = TreeExprBuilder::MakeIf(TreeExprBuilder::MakeField(condition),
                                             make_sum(), else_value, arrow::int32());
  auto root =
      TreeExprBuilder::MakeFunction("add", {conditional, make_sum()}, arrow::int32());
  auto expr = TreeExprBuilder::MakeExpression(
      root, arrow::field("merge_cse_out", arrow::int32()));

  auto configuration = std::make_shared<Configuration>(
      true, gandiva::default_function_registry(), /*dump_ir=*/true);
  std::shared_ptr<Projector> projector;
  ASSERT_OK(Projector::Make(schema, {expr}, configuration, &projector));

  ASSERT_OK_AND_ASSIGN(auto unoptimized_ir, projector->DumpUnoptimizedIR());
  const auto unoptimized_expr_ir = ExtractFunctionIR(unoptimized_ir, "expr_0_0");
  ASSERT_FALSE(unoptimized_expr_ir.empty());
  EXPECT_EQ(5, CountOccurrences(unoptimized_expr_ir, "call i32 @add_int32_int32"));
  EXPECT_NE(std::string::npos, unoptimized_expr_ir.find("res_value = phi"));

  auto conditions =
      MakeArrowArrayBool({true, false, false, true}, {true, true, false, true});
  auto left_values = MakeArrowArrayInt32({1, 2, 3, 4}, {true, true, true, false});
  auto right_values = MakeArrowArrayInt32({10, 20, 30, 40});
  auto expected = MakeArrowArrayInt32({22, 45, 67, 0}, {true, true, true, false});
  ExpectProjectorOutput(projector, schema, {conditions, left_values, right_values},
                        expected, pool_);
}

TEST_F(TestProjector, TestUnsafeFunctionsAreNotCommoned) {
  auto dividend = arrow::field("unsafe_cse_dividend", arrow::int32());
  auto divisor = arrow::field("unsafe_cse_divisor", arrow::int32());
  auto schema = arrow::schema({dividend, divisor});

  auto make_divide = [&] {
    return TreeExprBuilder::MakeFunction(
        "divide",
        {TreeExprBuilder::MakeField(dividend), TreeExprBuilder::MakeField(divisor)},
        arrow::int32());
  };
  auto root = TreeExprBuilder::MakeFunction("add", {make_divide(), make_divide()},
                                            arrow::int32());
  auto expr = TreeExprBuilder::MakeExpression(
      root, arrow::field("unsafe_cse_divide_out", arrow::int32()));

  auto configuration = std::make_shared<Configuration>(
      true, gandiva::default_function_registry(), /*dump_ir=*/true);
  std::shared_ptr<Projector> projector;
  ASSERT_OK(Projector::Make(schema, {expr}, configuration, &projector));

  ASSERT_OK_AND_ASSIGN(auto unoptimized_ir, projector->DumpUnoptimizedIR());
  const auto unoptimized_expr_ir = ExtractFunctionIR(unoptimized_ir, "expr_0_0");
  ASSERT_FALSE(unoptimized_expr_ir.empty());
  EXPECT_EQ(2, CountOccurrences(unoptimized_expr_ir, "call i32 @divide_int32_int32"));

  auto dividends = MakeArrowArrayInt32({4, 8});
  auto divisors = MakeArrowArrayInt32({2, 0});
  auto batch = arrow::RecordBatch::Make(schema, 2, {dividends, divisors});
  arrow::ArrayVector outputs;
  auto status = projector->Evaluate(*batch, pool_, &outputs);
  EXPECT_EQ(StatusCode::ExecutionError, status.code());
  EXPECT_NE(std::string::npos, status.message().find("divide by zero error"));
}

TEST_F(TestProjector, TestContextFunctionsAreNotCommoned) {
  auto value = arrow::field("context_cse_value", arrow::int64());
  auto schema = arrow::schema({value});

  auto make_chr = [&] {
    return TreeExprBuilder::MakeFunction("chr", {TreeExprBuilder::MakeField(value)},
                                         arrow::utf8());
  };
  auto root =
      TreeExprBuilder::MakeFunction("equal", {make_chr(), make_chr()}, arrow::boolean());
  auto expr = TreeExprBuilder::MakeExpression(
      root, arrow::field("context_cse_out", arrow::boolean()));

  auto configuration = std::make_shared<Configuration>(
      true, gandiva::default_function_registry(), /*dump_ir=*/true);
  std::shared_ptr<Projector> projector;
  ASSERT_OK(Projector::Make(schema, {expr}, configuration, &projector));

  ASSERT_OK_AND_ASSIGN(auto unoptimized_ir, projector->DumpUnoptimizedIR());
  const auto unoptimized_expr_ir = ExtractFunctionIR(unoptimized_ir, "expr_0_0");
  ASSERT_FALSE(unoptimized_expr_ir.empty());
  EXPECT_EQ(2, CountOccurrences(unoptimized_expr_ir, "@chr_int64("));

  auto values = MakeArrowArrayInt64({65, 340, -5, 84}, {true, true, true, false});
  auto expected =
      MakeArrowArrayBool({true, true, true, false}, {true, true, true, false});
  ExpectProjectorOutput(projector, schema, {values}, expected, pool_);
}

TEST_F(TestProjector, TestHolderFunctionsAreNotCommoned) {
  auto dummy = arrow::field("holder_cse_dummy", arrow::int32());
  auto schema = arrow::schema({dummy});

  auto make_random = [] {
    return TreeExprBuilder::MakeFunction("random", {}, arrow::float64());
  };
  auto root = TreeExprBuilder::MakeFunction("subtract", {make_random(), make_random()},
                                            arrow::float64());
  auto expr = TreeExprBuilder::MakeExpression(
      root, arrow::field("holder_cse_out", arrow::float64()));

  auto configuration = std::make_shared<Configuration>(
      true, gandiva::default_function_registry(), /*dump_ir=*/true);
  std::shared_ptr<Projector> projector;
  ASSERT_OK(Projector::Make(schema, {expr}, configuration, &projector));

  ASSERT_OK_AND_ASSIGN(auto unoptimized_ir, projector->DumpUnoptimizedIR());
  const auto unoptimized_expr_ir = ExtractFunctionIR(unoptimized_ir, "expr_0_0");
  ASSERT_FALSE(unoptimized_expr_ir.empty());
  EXPECT_EQ(2, CountOccurrences(unoptimized_expr_ir, "call double @gdv_fn_random"));

  constexpr int kNumRecords = 64;
  auto dummy_values = MakeArrowArrayInt32(std::vector<int32_t>(kNumRecords, 0));
  auto batch = arrow::RecordBatch::Make(schema, kNumRecords, {dummy_values});
  arrow::ArrayVector outputs;
  ASSERT_OK(projector->Evaluate(*batch, pool_, &outputs));
  auto result = std::dynamic_pointer_cast<arrow::DoubleArray>(outputs[0]);
  ASSERT_NE(nullptr, result);
  ASSERT_EQ(0, result->null_count());
  for (int64_t i = 0; i < result->length(); ++i) {
    EXPECT_GT(result->Value(i), -1.0);
    EXPECT_LT(result->Value(i), 1.0);
  }
}

TEST_F(TestProjector, TestIfAlgebraicFoldIsNotApplied) {
  auto condition_field = arrow::field("generated_if_cond", arrow::boolean());
  auto value_field = arrow::field("generated_if_value", arrow::int32());
  auto schema = arrow::schema({condition_field, value_field});

  auto condition = TreeExprBuilder::MakeField(condition_field);
  auto then_node = TreeExprBuilder::MakeField(value_field);
  auto else_node = TreeExprBuilder::MakeField(value_field);
  auto if_node = TreeExprBuilder::MakeIf(condition, then_node, else_node, arrow::int32());
  auto expr = TreeExprBuilder::MakeExpression(
      if_node, arrow::field("generated_if_out", arrow::int32()));

  auto configuration = std::make_shared<Configuration>(
      true, gandiva::default_function_registry(), /*dump_ir=*/true);
  std::shared_ptr<Projector> projector;
  ASSERT_OK(Projector::Make(schema, {expr}, configuration, &projector));

  ASSERT_OK_AND_ASSIGN(auto unoptimized_ir, projector->DumpUnoptimizedIR());
  const auto unoptimized_expr_ir = ExtractFunctionIR(unoptimized_ir, "expr_0_0");
  ASSERT_FALSE(unoptimized_expr_ir.empty());

  EXPECT_NE(std::string::npos, unoptimized_expr_ir.find("generated_if_value"));
  EXPECT_NE(std::string::npos, unoptimized_expr_ir.find("generated_if_cond"));
  EXPECT_NE(std::string::npos, unoptimized_expr_ir.find("then:"));
  EXPECT_NE(std::string::npos, unoptimized_expr_ir.find("else:"));
  EXPECT_NE(std::string::npos, unoptimized_expr_ir.find("validAndMatch"));
  EXPECT_NE(std::string::npos, unoptimized_expr_ir.find("res_value = phi"));

  auto conditions =
      MakeArrowArrayBool({true, false, false, true}, {true, true, false, true});
  auto values = MakeArrowArrayInt32({7, 8, 9, 10}, {true, false, true, true});
  auto expected = MakeArrowArrayInt32({7, 0, 9, 10}, {true, false, true, true});
  ExpectProjectorOutput(projector, schema, {conditions, values}, expected, pool_);
}

TEST_F(TestProjector, TestBooleanAlgebraicFoldIsNotApplied) {
  auto field0 = arrow::field("generated_bool_f0", arrow::boolean());
  auto field1 = arrow::field("generated_bool_f1", arrow::boolean());
  auto schema = arrow::schema({field0, field1});

  auto make_and = [&]() {
    return TreeExprBuilder::MakeAnd(
        {TreeExprBuilder::MakeField(field0), TreeExprBuilder::MakeField(field1)});
  };
  auto bool_expr = TreeExprBuilder::MakeOr({make_and(), make_and()});
  auto expr = TreeExprBuilder::MakeExpression(
      bool_expr, arrow::field("generated_bool_out", arrow::boolean()));

  auto configuration = std::make_shared<Configuration>(
      true, gandiva::default_function_registry(), /*dump_ir=*/true);
  std::shared_ptr<Projector> projector;
  ASSERT_OK(Projector::Make(schema, {expr}, configuration, &projector));

  ASSERT_OK_AND_ASSIGN(auto unoptimized_ir, projector->DumpUnoptimizedIR());
  const auto unoptimized_expr_ir = ExtractFunctionIR(unoptimized_ir, "expr_0_0");
  ASSERT_FALSE(unoptimized_expr_ir.empty());

  EXPECT_GT(CountOccurrences(unoptimized_expr_ir, "short_circuit"), 0);
  EXPECT_GT(CountOccurrences(unoptimized_expr_ir, "non_short_circuit"), 0);
  EXPECT_GT(CountOccurrences(unoptimized_expr_ir, "res_value = phi"), 0);

  auto input0 = MakeArrowArrayBool({true, true, false, false, false},
                                   {true, true, true, false, false});
  auto input1 = MakeArrowArrayBool({true, false, true, true, false},
                                   {true, false, false, true, true});
  auto expected = MakeArrowArrayBool({true, false, false, false, false},
                                     {true, false, true, false, true});
  ExpectProjectorOutput(projector, schema, {input0, input1}, expected, pool_);
}

TEST_F(TestProjector, TestNestedBetweenDoesNotReuseAcrossBooleanControlFlow) {
  auto value = arrow::field("nested_between_value", arrow::int32());
  auto lower = arrow::field("nested_between_lower", arrow::int32());
  auto upper = arrow::field("nested_between_upper", arrow::int32());
  auto schema = arrow::schema({value, lower, upper});

  auto make_between = [&]() {
    auto ge_lower = TreeExprBuilder::MakeFunction(
        "greater_than_or_equal_to",
        {TreeExprBuilder::MakeField(value), TreeExprBuilder::MakeField(lower)},
        arrow::boolean());
    auto le_upper = TreeExprBuilder::MakeFunction(
        "less_than_or_equal_to",
        {TreeExprBuilder::MakeField(value), TreeExprBuilder::MakeField(upper)},
        arrow::boolean());
    return TreeExprBuilder::MakeAnd({ge_lower, le_upper});
  };

  auto nested_between = TreeExprBuilder::MakeAnd(
      {make_between(), TreeExprBuilder::MakeOr({make_between(), make_between()})});
  auto expr = TreeExprBuilder::MakeExpression(
      nested_between, arrow::field("nested_between_out", arrow::boolean()));

  auto configuration = std::make_shared<Configuration>(
      true, gandiva::default_function_registry(), /*dump_ir=*/true);
  std::shared_ptr<Projector> projector;
  ASSERT_OK(Projector::Make(schema, {expr}, configuration, &projector));

  ASSERT_OK_AND_ASSIGN(auto unoptimized_ir, projector->DumpUnoptimizedIR());
  const auto unoptimized_expr_ir = ExtractFunctionIR(unoptimized_ir, "expr_0_0");
  ASSERT_FALSE(unoptimized_expr_ir.empty());

  EXPECT_EQ(3, CountOccurrences(unoptimized_expr_ir,
                                "call i1 @greater_than_or_equal_to_int32_int32"));
  EXPECT_EQ(3, CountOccurrences(unoptimized_expr_ir,
                                "call i1 @less_than_or_equal_to_int32_int32"));

  auto values = MakeArrowArrayInt32({5, 1, 10, 7, 4}, {true, true, true, true, false});
  auto lowers = MakeArrowArrayInt32({1, 2, 10, 6, 0}, {true, true, true, false, true});
  auto uppers = MakeArrowArrayInt32({10, 5, 10, 9, 10});
  auto expected = MakeArrowArrayBool({true, false, true, false, false},
                                     {true, true, true, false, false});
  ExpectProjectorOutput(projector, schema, {values, lowers, uppers}, expected, pool_);
}

TEST_F(TestProjector, TestExtendedMath) {
#ifdef __aarch64__
  GTEST_SKIP() << "Failed on aarch64 with 'JIT session error: Symbols not found: [ "
                  "__multf3, __subtf3, __trunctfdf2, __extenddftf2, __divtf3 ]'";
#endif
  // schema for input fields
  auto field0 = arrow::field("f0", arrow::float64());
  auto field1 = arrow::field("f1", arrow::float64());
  auto schema = arrow::schema({field0, field1});

  // output fields
  auto field_cbrt = arrow::field("cbrt", arrow::float64());
  auto field_exp = arrow::field("exp", arrow::float64());
  auto field_log = arrow::field("log", arrow::float64());
  auto field_log10 = arrow::field("log10", arrow::float64());
  auto field_logb = arrow::field("logb", arrow::float64());
  auto field_power = arrow::field("power", arrow::float64());
  auto field_sin = arrow::field("sin", arrow::float64());
  auto field_cos = arrow::field("cos", arrow::float64());
  auto field_asin = arrow::field("asin", arrow::float64());
  auto field_acos = arrow::field("acos", arrow::float64());
  auto field_tan = arrow::field("tan", arrow::float64());
  auto field_atan = arrow::field("atan", arrow::float64());
  auto field_sinh = arrow::field("sinh", arrow::float64());
  auto field_cosh = arrow::field("cosh", arrow::float64());
  auto field_tanh = arrow::field("tanh", arrow::float64());
  auto field_atan2 = arrow::field("atan2", arrow::float64());
  auto field_cot = arrow::field("cot", arrow::float64());
  auto field_radians = arrow::field("radians", arrow::float64());
  auto field_degrees = arrow::field("degrees", arrow::float64());
  auto field_udfdegrees = arrow::field("udfdegrees", arrow::float64());
  auto field_ln = arrow::field("ln", arrow::float64());

  // Build expression
  auto cbrt_expr = TreeExprBuilder::MakeExpression("cbrt", {field0}, field_cbrt);
  auto exp_expr = TreeExprBuilder::MakeExpression("exp", {field0}, field_exp);
  auto log_expr = TreeExprBuilder::MakeExpression("log", {field0}, field_log);
  auto ln_expr = TreeExprBuilder::MakeExpression("ln", {field0}, field_ln);
  auto log10_expr = TreeExprBuilder::MakeExpression("log10", {field0}, field_log10);
  auto logb_expr = TreeExprBuilder::MakeExpression("log", {field0, field1}, field_logb);
  auto power_expr =
      TreeExprBuilder::MakeExpression("power", {field0, field1}, field_power);
  auto sin_expr = TreeExprBuilder::MakeExpression("sin", {field0}, field_sin);
  auto cos_expr = TreeExprBuilder::MakeExpression("cos", {field0}, field_cos);
  auto asin_expr = TreeExprBuilder::MakeExpression("asin", {field0}, field_asin);
  auto acos_expr = TreeExprBuilder::MakeExpression("acos", {field0}, field_acos);
  auto tan_expr = TreeExprBuilder::MakeExpression("tan", {field0}, field_tan);
  auto atan_expr = TreeExprBuilder::MakeExpression("atan", {field0}, field_atan);
  auto sinh_expr = TreeExprBuilder::MakeExpression("sinh", {field0}, field_sinh);
  auto cosh_expr = TreeExprBuilder::MakeExpression("cosh", {field0}, field_cosh);
  auto tanh_expr = TreeExprBuilder::MakeExpression("tanh", {field0}, field_tanh);
  auto atan2_expr =
      TreeExprBuilder::MakeExpression("atan2", {field0, field1}, field_atan2);
  auto cot_expr = TreeExprBuilder::MakeExpression("cot", {field0}, field_cot);
  auto radians_expr = TreeExprBuilder::MakeExpression("radians", {field0}, field_radians);
  auto degrees_expr = TreeExprBuilder::MakeExpression("degrees", {field0}, field_degrees);
  auto udfdegrees_expr =
      TreeExprBuilder::MakeExpression("udfdegrees", {field0}, field_udfdegrees);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(
      schema,
      {cbrt_expr,    exp_expr,     log_expr,       ln_expr,   log10_expr, logb_expr,
       power_expr,   sin_expr,     cos_expr,       asin_expr, acos_expr,  tan_expr,
       atan_expr,    sinh_expr,    cosh_expr,      tanh_expr, atan2_expr, cot_expr,
       radians_expr, degrees_expr, udfdegrees_expr},
      TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 4;
  std::vector<double> input0 = {16, 10, -14, 8.3};
  std::vector<double> input1 = {2, 3, 5, 7};
  std::vector<bool> validity = {true, true, true, true};

  auto array0 = MakeArrowArray<arrow::DoubleType, double>(input0, validity);
  auto array1 = MakeArrowArray<arrow::DoubleType, double>(input1, validity);

  // expected output
  std::vector<double> cbrt_vals;
  std::vector<double> exp_vals;
  std::vector<double> log_vals;
  std::vector<double> log10_vals;
  std::vector<double> logb_vals;
  std::vector<double> power_vals;
  std::vector<double> sin_vals;
  std::vector<double> cos_vals;
  std::vector<double> asin_vals;
  std::vector<double> acos_vals;
  std::vector<double> tan_vals;
  std::vector<double> atan_vals;
  std::vector<double> sinh_vals;
  std::vector<double> cosh_vals;
  std::vector<double> tanh_vals;
  std::vector<double> atan2_vals;
  std::vector<double> cot_vals;
  std::vector<double> radians_vals;
  std::vector<double> degrees_vals;
  std::vector<double> udfdegrees_vals;
  std::vector<double> ln_vals;
  for (int i = 0; i < num_records; i++) {
    cbrt_vals.push_back(static_cast<double>(cbrtl(input0[i])));
    exp_vals.push_back(static_cast<double>(expl(input0[i])));
    log_vals.push_back(static_cast<double>(logl(input0[i])));
    ln_vals.push_back(static_cast<double>(logl(input0[i])));
    log10_vals.push_back(static_cast<double>(log10l(input0[i])));
    logb_vals.push_back(static_cast<double>(logl(input1[i]) / logl(input0[i])));
    power_vals.push_back(static_cast<double>(powl(input0[i], input1[i])));
    sin_vals.push_back(static_cast<double>(sin(input0[i])));
    cos_vals.push_back(static_cast<double>(cos(input0[i])));
    asin_vals.push_back(static_cast<double>(asin(input0[i])));
    acos_vals.push_back(static_cast<double>(acos(input0[i])));
    tan_vals.push_back(static_cast<double>(tan(input0[i])));
    atan_vals.push_back(static_cast<double>(atan(input0[i])));
    sinh_vals.push_back(static_cast<double>(sinh(input0[i])));
    cosh_vals.push_back(static_cast<double>(cosh(input0[i])));
    tanh_vals.push_back(static_cast<double>(tanh(input0[i])));
    atan2_vals.push_back(static_cast<double>(atan2(input0[i], input1[i])));
    cot_vals.push_back(static_cast<double>(tan(M_PI / 2 - input0[i])));
    radians_vals.push_back(static_cast<double>(input0[i] * M_PI / 180.0));
    degrees_vals.push_back(static_cast<double>(input0[i] * 180.0 / M_PI));
    udfdegrees_vals.push_back(static_cast<double>(input0[i] * 180.0 / M_PI));
  }
  auto expected_cbrt = MakeArrowArray<arrow::DoubleType, double>(cbrt_vals, validity);
  auto expected_exp = MakeArrowArray<arrow::DoubleType, double>(exp_vals, validity);
  auto expected_log = MakeArrowArray<arrow::DoubleType, double>(log_vals, validity);
  auto expected_log10 = MakeArrowArray<arrow::DoubleType, double>(log10_vals, validity);
  auto expected_logb = MakeArrowArray<arrow::DoubleType, double>(logb_vals, validity);
  auto expected_power = MakeArrowArray<arrow::DoubleType, double>(power_vals, validity);
  auto expected_sin = MakeArrowArray<arrow::DoubleType, double>(sin_vals, validity);
  auto expected_cos = MakeArrowArray<arrow::DoubleType, double>(cos_vals, validity);
  auto expected_asin = MakeArrowArray<arrow::DoubleType, double>(asin_vals, validity);
  auto expected_acos = MakeArrowArray<arrow::DoubleType, double>(acos_vals, validity);
  auto expected_tan = MakeArrowArray<arrow::DoubleType, double>(tan_vals, validity);
  auto expected_atan = MakeArrowArray<arrow::DoubleType, double>(atan_vals, validity);
  auto expected_sinh = MakeArrowArray<arrow::DoubleType, double>(sinh_vals, validity);
  auto expected_cosh = MakeArrowArray<arrow::DoubleType, double>(cosh_vals, validity);
  auto expected_tanh = MakeArrowArray<arrow::DoubleType, double>(tanh_vals, validity);
  auto expected_atan2 = MakeArrowArray<arrow::DoubleType, double>(atan2_vals, validity);
  auto expected_cot = MakeArrowArray<arrow::DoubleType, double>(cot_vals, validity);
  auto expected_radians =
      MakeArrowArray<arrow::DoubleType, double>(radians_vals, validity);
  auto expected_degrees =
      MakeArrowArray<arrow::DoubleType, double>(degrees_vals, validity);
  auto expected_udfdegrees =
      MakeArrowArray<arrow::DoubleType, double>(udfdegrees_vals, validity);
  auto expected_ln = MakeArrowArray<arrow::DoubleType, double>(ln_vals, validity);
  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  // Validate results
  double epsilon = 1E-13;
  int index = 0;
  EXPECT_ARROW_ARRAY_APPROX_EQUALS(expected_cbrt, outputs.at(index++), epsilon);
  EXPECT_ARROW_ARRAY_APPROX_EQUALS(expected_exp, outputs.at(index++), epsilon);
  EXPECT_ARROW_ARRAY_APPROX_EQUALS(expected_log, outputs.at(index++), epsilon);
  EXPECT_ARROW_ARRAY_APPROX_EQUALS(expected_ln, outputs.at(index++), epsilon);
  EXPECT_ARROW_ARRAY_APPROX_EQUALS(expected_log10, outputs.at(index++), epsilon);
  EXPECT_ARROW_ARRAY_APPROX_EQUALS(expected_logb, outputs.at(index++), epsilon);
  EXPECT_ARROW_ARRAY_APPROX_EQUALS(expected_power, outputs.at(index++), epsilon);
  EXPECT_ARROW_ARRAY_APPROX_EQUALS(expected_sin, outputs.at(index++), epsilon);
  EXPECT_ARROW_ARRAY_APPROX_EQUALS(expected_cos, outputs.at(index++), epsilon);
  EXPECT_ARROW_ARRAY_APPROX_EQUALS(expected_asin, outputs.at(index++), epsilon);
  EXPECT_ARROW_ARRAY_APPROX_EQUALS(expected_acos, outputs.at(index++), epsilon);
  EXPECT_ARROW_ARRAY_APPROX_EQUALS(expected_tan, outputs.at(index++), epsilon);
  EXPECT_ARROW_ARRAY_APPROX_EQUALS(expected_atan, outputs.at(index++), epsilon);
  EXPECT_ARROW_ARRAY_APPROX_EQUALS(expected_sinh, outputs.at(index++), 1E-08);
  EXPECT_ARROW_ARRAY_APPROX_EQUALS(expected_cosh, outputs.at(index++), 1E-08);
  EXPECT_ARROW_ARRAY_APPROX_EQUALS(expected_tanh, outputs.at(index++), epsilon);
  EXPECT_ARROW_ARRAY_APPROX_EQUALS(expected_atan2, outputs.at(index++), epsilon);
  EXPECT_ARROW_ARRAY_APPROX_EQUALS(expected_cot, outputs.at(index++), epsilon);
  EXPECT_ARROW_ARRAY_APPROX_EQUALS(expected_radians, outputs.at(index++), epsilon);
  EXPECT_ARROW_ARRAY_APPROX_EQUALS(expected_degrees, outputs.at(index++), epsilon);
  EXPECT_ARROW_ARRAY_APPROX_EQUALS(expected_udfdegrees, outputs.at(index++), epsilon);
}

TEST_F(TestProjector, TestFloatLessThan) {
  // schema for input fields
  auto field0 = field("f0", float32());
  auto field1 = field("f2", float32());
  auto schema = arrow::schema({field0, field1});

  // output fields
  auto field_result = field("res", boolean());

  // Build expression
  auto lt_expr =
      TreeExprBuilder::MakeExpression("less_than", {field0, field1}, field_result);

  // Build a projector for the expressions.
  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {lt_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 3;
  auto array0 = MakeArrowArrayFloat32({1.0f, 8.9f, 3.0f}, {true, true, false});
  auto array1 = MakeArrowArrayFloat32({4.0f, 3.4f, 6.8f}, {true, true, true});
  // expected output
  auto exp = MakeArrowArrayBool({true, false, false}, {true, true, false});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp, outputs.at(0));
}

TEST_F(TestProjector, TestIsNotNull) {
  // schema for input fields
  auto field0 = field("f0", float32());
  auto schema = arrow::schema({field0});

  // output fields
  auto field_result = field("res", boolean());

  // Build expression
  auto myexpr = TreeExprBuilder::MakeExpression("isnotnull", {field0}, field_result);

  // Build a projector for the expressions.
  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {myexpr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 3;
  auto array0 = MakeArrowArrayFloat32({1.0f, 8.9f, 3.0f}, {true, true, false});
  // expected output
  auto exp = MakeArrowArrayBool({true, true, false}, {true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp, outputs.at(0));
}

TEST_F(TestProjector, TestZeroCopy) {
  // schema for input fields
  auto field0 = field("f0", int32());
  auto schema = arrow::schema({field0});

  // output fields
  auto res = field("res", float32());

  // Build expression
  auto cast_expr = TreeExprBuilder::MakeExpression("castFLOAT4", {field0}, res);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {cast_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 4;
  auto array0 = MakeArrowArrayInt32({1, 2, 3, 4}, {true, true, true, false});
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  // expected output
  auto exp = MakeArrowArrayFloat32({1, 2, 3, 0}, {true, true, true, false});

  // allocate output buffers
  int64_t bitmap_sz = arrow::bit_util::BytesForBits(num_records);
  int64_t bitmap_capacity = arrow::bit_util::RoundUpToMultipleOf64(bitmap_sz);
  std::vector<uint8_t> bitmap(bitmap_capacity);
  std::shared_ptr<arrow::MutableBuffer> bitmap_buf =
      std::make_shared<arrow::MutableBuffer>(&bitmap[0], bitmap_capacity);

  int64_t data_sz = sizeof(float) * num_records;
  std::vector<uint8_t> data(bitmap_capacity);
  std::shared_ptr<arrow::MutableBuffer> data_buf =
      std::make_shared<arrow::MutableBuffer>(&data[0], data_sz);

  auto array_data =
      arrow::ArrayData::Make(float32(), num_records, {bitmap_buf, data_buf});

  // Evaluate expression
  status = projector->Evaluate(*in_batch, {array_data});
  EXPECT_TRUE(status.ok());

  // Validate results
  auto output = arrow::MakeArray(array_data);
  EXPECT_ARROW_ARRAY_EQUALS(exp, output);
}

TEST_F(TestProjector, TestZeroCopyNegative) {
  // schema for input fields
  auto field0 = field("f0", int32());
  auto schema = arrow::schema({field0});

  // output fields
  auto res = field("res", float32());

  // Build expression
  auto cast_expr = TreeExprBuilder::MakeExpression("castFLOAT4", {field0}, res);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {cast_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 4;
  auto array0 = MakeArrowArrayInt32({1, 2, 3, 4}, {true, true, true, false});
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  // expected output
  auto exp = MakeArrowArrayFloat32({1, 2, 3, 0}, {true, true, true, false});

  // allocate output buffers
  int64_t bitmap_sz = arrow::bit_util::BytesForBits(num_records);
  std::unique_ptr<uint8_t[]> bitmap(new uint8_t[bitmap_sz]);
  std::shared_ptr<arrow::MutableBuffer> bitmap_buf =
      std::make_shared<arrow::MutableBuffer>(bitmap.get(), bitmap_sz);

  int64_t data_sz = sizeof(float) * num_records;
  std::unique_ptr<uint8_t[]> data(new uint8_t[data_sz]);
  std::shared_ptr<arrow::MutableBuffer> data_buf =
      std::make_shared<arrow::MutableBuffer>(data.get(), data_sz);

  auto array_data =
      arrow::ArrayData::Make(float32(), num_records, {bitmap_buf, data_buf});

  // the batch can't be empty.
  auto bad_batch = arrow::RecordBatch::Make(schema, 0 /*num_records*/, {array0});
  status = projector->Evaluate(*bad_batch, {array_data});
  EXPECT_EQ(status.code(), StatusCode::Invalid);

  // the output array can't be null.
  std::shared_ptr<arrow::ArrayData> null_array_data;
  status = projector->Evaluate(*in_batch, {null_array_data});
  EXPECT_EQ(status.code(), StatusCode::Invalid);

  // the output array must have at least two buffers.
  auto bad_array_data = arrow::ArrayData::Make(float32(), num_records, {bitmap_buf});
  status = projector->Evaluate(*in_batch, {bad_array_data});
  EXPECT_EQ(status.code(), StatusCode::Invalid);

  // the output buffers must have sufficiently sized data_buf.
  std::shared_ptr<arrow::MutableBuffer> bad_data_buf =
      std::make_shared<arrow::MutableBuffer>(data.get(), data_sz - 1);
  auto bad_array_data2 =
      arrow::ArrayData::Make(float32(), num_records, {bitmap_buf, bad_data_buf});
  status = projector->Evaluate(*in_batch, {bad_array_data2});
  EXPECT_EQ(status.code(), StatusCode::Invalid);

  // the output buffers must have sufficiently sized bitmap_buf.
  std::shared_ptr<arrow::MutableBuffer> bad_bitmap_buf =
      std::make_shared<arrow::MutableBuffer>(bitmap.get(), bitmap_sz - 1);
  auto bad_array_data3 =
      arrow::ArrayData::Make(float32(), num_records, {bad_bitmap_buf, data_buf});
  status = projector->Evaluate(*in_batch, {bad_array_data3});
  EXPECT_EQ(status.code(), StatusCode::Invalid);
}

TEST_F(TestProjector, TestDivideZero) {
  // schema for input fields
  auto field0 = field("f0", int32());
  auto field1 = field("f2", int32());
  auto schema = arrow::schema({field0, field1});

  // output fields
  auto field_div = field("divide", int32());

  // Build expression
  auto div_expr = TreeExprBuilder::MakeExpression("divide", {field0, field1}, field_div);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {div_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 5;
  auto array0 = MakeArrowArrayInt32({2, 3, 4, 5, 6}, {true, true, true, true, true});
  auto array1 = MakeArrowArrayInt32({1, 2, 2, 0, 0}, {true, true, false, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_EQ(status.code(), StatusCode::ExecutionError);
  std::string expected_error = "divide by zero error";
  EXPECT_TRUE(status.message().find(expected_error) != std::string::npos);

  // Testing for second batch that has no error should succeed.
  num_records = 5;
  array0 = MakeArrowArrayInt32({2, 3, 4, 5, 6}, {true, true, true, true, true});
  array1 = MakeArrowArrayInt32({1, 2, 2, 1, 1}, {true, true, false, true, true});

  // prepare input record batch
  in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});
  // expected output
  auto exp = MakeArrowArrayInt32({2, 1, 2, 5, 6}, {true, true, false, true, true});

  // Evaluate expression
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp, outputs.at(0));
}

TEST_F(TestProjector, TestXor) {
  // schema for input fields
  auto field0 = field("f0", int32());
  auto field1 = field("f1", int32());
  auto schema = arrow::schema({field0, field1});

  // output fields
  auto field_xor = field("xor", int32());

  // Build expression
  auto mod_expr = TreeExprBuilder::MakeExpression("xor", {field0, field1}, field_xor);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {mod_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 4;
  auto array0 = MakeArrowArrayInt32({2, 3, 1, 20}, {true, true, true, true});
  auto array1 = MakeArrowArrayInt32({4, 1, 3, 0}, {true, true, true, true});
  // expected output
  auto exp_mod = MakeArrowArrayInt32({6, 2, 2, 20}, {true, true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_mod, outputs.at(0));
}

TEST_F(TestProjector, TestSoundex) {
  // schema for input fields
  auto field0 = field("f0", arrow::utf8());
  auto schema = arrow::schema({field0});

  // output fields
  auto field_base = field("soundex", arrow::utf8());

  // Build expression
  auto soundex_expr = TreeExprBuilder::MakeExpression("soundex", {field0}, field_base);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {soundex_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 11;
  auto array0 = MakeArrowArrayUtf8(
      {"test", "", "Miller", "abc", "democrat", "luke garcia", "alice ichabod", "Jjjice",
       "SACHS", "路-大学b路%$大", "a"},
      {true, true, true, true, true, true, true, true, true, true, true});
  // expected output
  auto exp_soundex = MakeArrowArrayUtf8(
      {"T230", "", "M460", "A120", "D526", "L226", "A422", "J200", "S220", "B000",
       "A000"},
      {true, true, true, true, true, true, true, true, true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_soundex, outputs.at(0));
}

TEST_F(TestProjector, TestModZero) {
  // schema for input fields
  auto field0 = field("f0", arrow::int64());
  auto field1 = field("f2", int32());
  auto schema = arrow::schema({field0, field1});

  // output fields
  auto field_div = field("mod", int32());

  // Build expression
  auto mod_expr = TreeExprBuilder::MakeExpression("mod", {field0, field1}, field_div);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {mod_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 4;
  auto array0 = MakeArrowArrayInt64({2, 3, 4, 5}, {true, true, true, true});
  auto array1 = MakeArrowArrayInt32({1, 2, 2, 0}, {true, true, false, true});
  // expected output
  auto exp_mod = MakeArrowArrayInt32({0, 1, 0, 5}, {true, true, false, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_mod, outputs.at(0));
}

TEST_F(TestProjector, TestModUnsigned) {
  // schema for input fields
  auto field0 = field("f0", arrow::uint64());
  auto field1 = field("f1", arrow::uint64());
  auto schema = arrow::schema({field0, field1});

  // output fields
  auto field_mod = field("mod", arrow::uint64());

  // Build expression
  auto mod_expr = TreeExprBuilder::MakeExpression("mod", {field0, field1}, field_mod);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {mod_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 4;
  auto array0 = MakeArrowArrayUint64({2, 3, 4, 5}, {true, true, true, true});
  auto array1 = MakeArrowArrayUint64({1, 2, 2, 3}, {true, true, false, true});
  // expected output
  auto exp_mod = MakeArrowArrayUint64({0, 1, 0, 2}, {true, true, false, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_mod, outputs.at(0));
}

TEST_F(TestProjector, TestPmod) {
  // schema for input fields
  auto field0 = field("f0", arrow::int64());
  auto field1 = field("f1", arrow::int64());
  auto schema = arrow::schema({field0, field1});

  // output fields
  auto field_pmod = field("pmod", arrow::int64());

  // Build expression
  auto pmod_expr = TreeExprBuilder::MakeExpression("pmod", {field0, field1}, field_pmod);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {pmod_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 4;
  auto array0 = MakeArrowArrayInt64({3, 4, -3, -4}, {true, true, true, true});
  auto array1 = MakeArrowArrayInt64({4, 3, 4, 3}, {true, true, true, true});
  // expected output
  auto exp_pmod = MakeArrowArrayInt64({3, 1, 1, 2}, {true, true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_pmod, outputs.at(0));
}

TEST_F(TestProjector, TestGreatestLeast) {
  // schema for input fields
  auto f0 = field("f0", int32());
  auto f1 = field("f1", int32());
  auto f2 = field("f2", int32());
  auto schema = arrow::schema({f0, f1, f2});

  // output fields
  auto field_greatest = field("greatest", int32());
  auto field_least = field("least", int32());

  // Build expression
  auto greatest_expr =
      TreeExprBuilder::MakeExpression("greatest", {f0, f1, f2}, field_greatest);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {greatest_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 4;
  auto a0 = MakeArrowArrayInt32({10, 20, 30, 40}, {true, true, true, true});
  auto a1 = MakeArrowArrayInt32({2, 8, 50, 25}, {true, true, true, true});
  auto a2 = MakeArrowArrayInt32({526, 32, 9, -5}, {true, true, true, true});
  // expected output
  auto exp_greatest = MakeArrowArrayInt32({526, 32, 50, 40}, {true, true, true, true});
  auto exp_least = MakeArrowArrayInt32({2, 8, 9, -5}, {true, true, true, true});

  // GREATEST
  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {a0, a1, a2});
  // Evaluate expression
  arrow::ArrayVector outputs_grt;
  status = projector->Evaluate(*in_batch, pool_, &outputs_grt);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_greatest, outputs_grt.at(0));

  // LEAST
  // Reproduce the same test now for the least operator
  auto least_expr = TreeExprBuilder::MakeExpression("least", {f0, f1, f2}, field_least);
  status = Projector::Make(schema, {least_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Evaluate expression
  arrow::ArrayVector outputs_lst;
  status = projector->Evaluate(*in_batch, pool_, &outputs_lst);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_least, outputs_lst.at(0));
}

TEST_F(TestProjector, TestPositiveNegative) {
  // schema for input fields
  auto field0 = field("f0", int32());
  auto field1 = field("f1", int64());
  auto schema = arrow::schema({field0, field1});

  // output fields
  auto field_pos = field("positive", int32());
  auto field_pos2 = field("positive2", int64());

  // Build expression for POSITIVE function
  auto pos_expr = TreeExprBuilder::MakeExpression("positive", {field0}, field_pos);
  auto pos_expr2 = TreeExprBuilder::MakeExpression("positive", {field1}, field_pos2);

  std::shared_ptr<Projector> projector;
  auto status =
      Projector::Make(schema, {pos_expr, pos_expr2}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 4;
  auto array0 = MakeArrowArrayInt32({2, 3, 4, 5}, {true, true, true, true});
  auto array1 = MakeArrowArrayInt64({100, 200, 300, 400}, {true, true, true, true});
  // expected output
  auto exp_pos = MakeArrowArrayInt32({2, 3, 4, 5}, {true, true, true, true});
  auto exp_pos2 = MakeArrowArrayInt64({100, 200, 300, 400}, {true, true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_pos, outputs.at(0));
  EXPECT_ARROW_ARRAY_EQUALS(exp_pos2, outputs.at(1));

  // Build expression for NEG function
  auto neg_expr = TreeExprBuilder::MakeExpression("negative", {field0}, field_pos);
  auto neg_expr2 = TreeExprBuilder::MakeExpression("negative", {field1}, field_pos2);

  status =
      Projector::Make(schema, {neg_expr, neg_expr2}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // expected output
  auto exp_neg = MakeArrowArrayInt32({-2, -3, -4, -5}, {true, true, true, true});
  auto exp_neg2 = MakeArrowArrayInt64({-100, -200, -300, -400}, {true, true, true, true});

  // Evaluate expression
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_neg, outputs.at(0));
  EXPECT_ARROW_ARRAY_EQUALS(exp_neg2, outputs.at(1));
}

TEST_F(TestProjector, TestNegativeMonthInterval) {
  // schema for input fields
  auto field0 = field("f0", arrow::month_interval());
  auto schema = arrow::schema({field0});

  // output fields
  auto field_pos = field("result", arrow::month_interval());

  // Build expression for NEGATIVE function
  auto pos_expr = TreeExprBuilder::MakeExpression("negative", {field0}, field_pos);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {pos_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 6;

  std::shared_ptr<arrow::Array> array0, exp_pos;
  arrow::ArrayFromVector<arrow::MonthIntervalType>(
      arrow::month_interval(), {true, true, true, true, true, true},
      {2, -2, 10250, 2147483647, 4, -4}, &array0);

  // expected output
  arrow::ArrayFromVector<arrow::MonthIntervalType>(
      arrow::month_interval(), {true, true, true, true, true, true},
      {-2, 2, -10250, -2147483647, -4, 4}, &exp_pos);

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_pos, outputs.at(0));
}

TEST_F(TestProjector, TestNegativeIntervalTypeDayTime) {
  // schema for input fields
  auto field0 = field("f1", arrow::day_time_interval());
  auto schema = arrow::schema({field0});

  // output fields
  auto output_negative = field("result", arrow::day_time_interval());

  // Build expression for POSITIVE function
  auto pos_expr = TreeExprBuilder::MakeExpression("negative", {field0}, output_negative);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {pos_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 7;

  std::shared_ptr<arrow::Array> array_day_interval, array_day_interval_output;
  arrow::ArrayFromVector<arrow::DayTimeIntervalType,
                         arrow::DayTimeIntervalType::DayMilliseconds>(
      arrow::day_time_interval(), {true, true, true, true, true, true, true},
      {{2, 2},
       {-2, -2},
       {10250, 3600000},
       {2147483647, 2147483647},
       {4, 1500},
       {-4, -1500},
       {-2147483647, -2147483647}},
      &array_day_interval);

  // expected output
  arrow::ArrayFromVector<arrow::DayTimeIntervalType,
                         arrow::DayTimeIntervalType::DayMilliseconds>(
      arrow::day_time_interval(), {true, true, true, true, true, true, true},
      {{-2, -2},
       {2, 2},
       {-10250, -3600000},
       {-2147483647, -2147483647},
       {-4, -1500},
       {4, 1500},
       {2147483647, 2147483647}},
      &array_day_interval_output);

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array_day_interval});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(array_day_interval_output, outputs.at(0));
}

TEST_F(TestProjector, TestConcat) {
  // schema for input fields
  auto field0 = field("f0", arrow::utf8());
  auto field1 = field("f1", arrow::utf8());
  auto schema = arrow::schema({field0, field1});

  // output fields
  auto field_concat = field("concat", arrow::utf8());

  // Build expression
  auto concat_expr =
      TreeExprBuilder::MakeExpression("concat", {field0, field1}, field_concat);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {concat_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 6;
  auto array0 = MakeArrowArrayUtf8({"ab", "", "ab", "invalid", "valid", "invalid"},
                                   {true, true, true, false, true, false});
  auto array1 = MakeArrowArrayUtf8({"cd", "cd", "", "valid", "invalid", "invalid"},
                                   {true, true, true, true, false, false});
  // expected output
  auto exp_concat = MakeArrowArrayUtf8({"abcd", "cd", "ab", "valid", "valid", ""},
                                       {true, true, true, true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_concat, outputs.at(0));
}

TEST_F(TestProjector, TestLevenshtein) {
  // schema for input fields
  auto f0 = field("f0", arrow::utf8());
  auto f1 = field("f1", arrow::utf8());
  auto schema = arrow::schema({f0, f1});

  // output fields
  auto field_lev = field("levenshtein", arrow::int32());

  // Build expression
  auto lev_expr = TreeExprBuilder::MakeExpression("levenshtein", {f0, f1}, field_lev);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {lev_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 10;
  auto array0 =
      MakeArrowArrayUtf8({"cat", "task", "", "a", "a", "Test String1", "TEST STRING1",
                          "Test String1", "", ""},
                         {true, true, true, true, true, true, true, true, true, true});
  auto array1 =
      MakeArrowArrayUtf8({"coat", "test", "a", "", "abbbbbbbbbb", "Test String2",
                          "test string2", "", "Test String2", ""},
                         {true, true, true, true, true, true, true, true, true, true});
  // expected output
  auto exp_lev =
      MakeArrowArrayInt32({1, 2, 1, 1, 10, 1, 11, 12, 12, 0},
                          {true, true, true, true, true, true, true, true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_lev, outputs.at(0));
}

// Before this fix, per-row arena scratch space was released after each row only if the
// expression contained a function that returned a string. levenshtein returns an int32
// but takes (shorter_len + 1) * 2 ints of arena scratch per row, so on its own it holds
// that memory until the end of the batch.
TEST_F(TestProjector, TestLevenshteinArenaGrowth) {
  constexpr int kNumRecords = 1 << 18;
  constexpr int kStringLen = 16;
  // About 35 MiB of scratch for the whole batch if it is not released row by row.
  constexpr int64_t kScratchBytes =
      static_cast<int64_t>(kNumRecords) * (kStringLen + 1) * 2 * sizeof(int);
  // Outputs and one arena chunk need about 1 MiB when it is released, so this leaves a
  // wide margin on both sides.
  constexpr int64_t kMaxBatchBytes = kScratchBytes / 4;

  auto f0 = field("f0", arrow::utf8());
  auto f1 = field("f1", arrow::utf8());
  auto schema = arrow::schema({f0, f1});
  auto field_lev = field("levenshtein", arrow::int32());

  std::string left(kStringLen, 'a');
  std::string right = left;
  right[0] = 'b';
  std::vector<std::string> lefts(kNumRecords, left);
  std::vector<std::string> rights(kNumRecords, right);
  std::vector<bool> validity(kNumRecords, true);
  std::vector<int32_t> expected_values(kNumRecords, 1);
  auto in_batch = arrow::RecordBatch::Make(
      schema, kNumRecords,
      {MakeArrowArrayUtf8(lefts, validity), MakeArrowArrayUtf8(rights, validity)});
  auto expected = MakeArrowArrayInt32(expected_values, validity);

  auto expression = TreeExprBuilder::MakeExpression("levenshtein", {f0, f1}, field_lev);
  std::shared_ptr<Projector> projector;
  ASSERT_OK(Projector::Make(schema, {expression}, TestConfiguration(), &projector));

  // The execution context's arena draws from the default pool, whichever pool is
  // passed to Evaluate, and returns everything by the end of the call. Measure the
  // bytes requested from the default pool during the call, not the live bytes.
  auto* default_pool = arrow::default_memory_pool();
  const int64_t before = default_pool->total_bytes_allocated();
  arrow::ArrayVector outputs;
  ASSERT_OK(projector->Evaluate(*in_batch, pool_, &outputs));
  const int64_t allocated = default_pool->total_bytes_allocated() - before;

  ASSERT_EQ(outputs.size(), 1);
  EXPECT_ARROW_ARRAY_EQUALS(expected, outputs[0]);
  EXPECT_LT(allocated, kMaxBatchBytes)
      << "allocated " << allocated / (1 << 20) << " MiB while evaluating " << kNumRecords
      << " rows; the arena is not released per row";
}

// upper() takes its result from the arena, but the expression returns an int32. The arena
// must still be released after each row.
TEST_F(TestProjector, TestNestedStringFunctionArenaGrowth) {
  constexpr int kNumRecords = 1 << 18;
  constexpr int kStringLen = 64;
  // 16 MiB of upper() results for the whole batch if they are not released row by row.
  constexpr int64_t kScratchBytes = static_cast<int64_t>(kNumRecords) * kStringLen;
  // Outputs and one arena chunk need about 1 MiB when it is released.
  constexpr int64_t kMaxBatchBytes = kScratchBytes / 4;

  auto in_field = field("in", arrow::utf8());
  auto schema = arrow::schema({in_field});
  auto upper = TreeExprBuilder::MakeFunction(
      "upper", {TreeExprBuilder::MakeField(in_field)}, arrow::utf8());
  auto length = TreeExprBuilder::MakeFunction("length", {upper}, arrow::int32());
  auto expr = TreeExprBuilder::MakeExpression(length, field("out", arrow::int32()));

  std::shared_ptr<Projector> projector;
  ASSERT_OK(Projector::Make(schema, {expr}, TestConfiguration(), &projector));

  std::vector<std::string> values(kNumRecords, std::string(kStringLen, 'a'));
  std::vector<bool> validity(kNumRecords, true);
  auto in_batch = arrow::RecordBatch::Make(schema, kNumRecords,
                                           {MakeArrowArrayUtf8(values, validity)});
  auto expected =
      MakeArrowArrayInt32(std::vector<int32_t>(kNumRecords, kStringLen), validity);

  auto* default_pool = arrow::default_memory_pool();
  const int64_t before = default_pool->total_bytes_allocated();
  arrow::ArrayVector outputs;
  ASSERT_OK(projector->Evaluate(*in_batch, pool_, &outputs));
  const int64_t allocated = default_pool->total_bytes_allocated() - before;

  EXPECT_ARROW_ARRAY_EQUALS(expected, outputs.at(0));
  EXPECT_LT(allocated, kMaxBatchBytes)
      << "allocated " << allocated / (1 << 20) << " MiB while evaluating " << kNumRecords
      << " rows; the arena is not released per row";
}

TEST_F(TestProjector, TestQuote) {
  // schema for input fields
  auto field0 = field("f0", arrow::utf8());
  auto schema = arrow::schema({field0});

  // output fields
  auto field_quote = field("quote", arrow::utf8());

  // Build expression
  auto quote_expr = TreeExprBuilder::MakeExpression("quote", {field0}, field_quote);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {quote_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 3;
  auto array0 = MakeArrowArrayUtf8({"dont", "don't", "'"}, {true, true, true});
  // expected output
  auto exp_quote =
      MakeArrowArrayUtf8({"'dont'", "'don\\'t'", "'\\''"}, {true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_quote, outputs.at(0));
}

TEST_F(TestProjector, TestChr) {
  // schema for input fields
  auto field0 = field("f0", int64());
  auto schema = arrow::schema({field0});

  // output fields
  auto field_chr = field("chr", arrow::utf8());

  // Build expression
  auto chr_expr = TreeExprBuilder::MakeExpression("chr", {field0}, field_chr);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {chr_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with code points spanning 1- to 4-byte UTF-8 encodings.
  // 65 -> "A", 237 -> "í" (U+00ED), 8364 -> "€" (U+20AC), 26085 -> "日" (U+65E5),
  // 128512 -> "😀" (U+1F600).
  int num_records = 5;
  auto array0 =
      MakeArrowArrayInt64({65, 237, 8364, 26085, 128512}, {true, true, true, true, true});
  // expected UTF-8 output
  auto exp_chr = MakeArrowArrayUtf8(
      {"A", "\xC3\xAD", "\xE2\x82\xAC", "\xE6\x97\xA5", "\xF0\x9F\x98\x80"},
      {true, true, true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_chr, outputs.at(0));
}

TEST_F(TestProjector, TestChrInvalidCodePoint) {
  // schema for input fields
  auto field0 = field("f0", int64());
  auto schema = arrow::schema({field0});

  // output fields
  auto field_chr = field("chr", arrow::utf8());

  // Build expression
  auto chr_expr = TreeExprBuilder::MakeExpression("chr", {field0}, field_chr);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {chr_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // A code point outside the valid Unicode range (here, a negative value) must
  // fail evaluation rather than wrap around.
  int num_records = 1;
  auto array0 = MakeArrowArrayInt64({-5}, {true});
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_FALSE(status.ok());
  EXPECT_NE(status.message().find("not a valid Unicode code point"), std::string::npos)
      << status.message();
  // The message should include the offending value for debuggability.
  EXPECT_NE(status.message().find("-5"), std::string::npos) << status.message();
}

TEST_F(TestProjector, TestBase64) {
  // schema for input fields
  auto field0 = field("f0", arrow::binary());
  auto schema = arrow::schema({field0});

  // output fields
  auto field_base = field("base64", arrow::utf8());

  // Build expression
  auto base_expr = TreeExprBuilder::MakeExpression("base64", {field0}, field_base);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {base_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 4;
  auto array0 =
      MakeArrowArrayBinary({"hello", "", "test", "hive"}, {true, true, true, true});
  // expected output
  auto exp_base = MakeArrowArrayUtf8({"aGVsbG8=", "", "dGVzdA==", "aGl2ZQ=="},
                                     {true, true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_base, outputs.at(0));
}

TEST_F(TestProjector, TestUnbase64) {
  // schema for input fields
  auto field0 = field("f0", arrow::utf8());
  auto schema = arrow::schema({field0});

  // output fields
  auto field_base = field("base64", arrow::binary());

  // Build expression
  auto base_expr = TreeExprBuilder::MakeExpression("unbase64", {field0}, field_base);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {base_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 4;
  auto array0 = MakeArrowArrayUtf8({"aGVsbG8=", "", "dGVzdA==", "aGl2ZQ=="},
                                   {true, true, true, true});
  // expected output
  auto exp_unbase =
      MakeArrowArrayBinary({"hello", "", "test", "hive"}, {true, true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_unbase, outputs.at(0));
}

TEST_F(TestProjector, TestLeftString) {
  // schema for input fields
  auto field0 = field("f0", arrow::utf8());
  auto field1 = field("f1", arrow::int32());
  auto schema = arrow::schema({field0, field1});

  // output fields
  auto field_concat = field("left", arrow::utf8());

  // Build expression
  auto concat_expr =
      TreeExprBuilder::MakeExpression("left", {field0, field1}, field_concat);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {concat_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 6;
  auto array0 = MakeArrowArrayUtf8({"ab", "", "ab", "invalid", "valid", "invalid"},
                                   {true, true, true, true, true, true});
  auto array1 =
      MakeArrowArrayInt32({1, 500, 2, -5, 5, 0}, {true, true, true, true, true, true});
  // expected output
  auto exp_left = MakeArrowArrayUtf8({"a", "", "ab", "in", "valid", ""},
                                     {true, true, true, true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_left, outputs.at(0));
}

TEST_F(TestProjector, TestRightString) {
  // schema for input fields
  auto field0 = field("f0", arrow::utf8());
  auto field1 = field("f1", arrow::int32());
  auto schema = arrow::schema({field0, field1});

  // output fields
  auto field_concat = field("right", arrow::utf8());

  // Build expression
  auto concat_expr =
      TreeExprBuilder::MakeExpression("right", {field0, field1}, field_concat);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {concat_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 6;
  auto array0 = MakeArrowArrayUtf8({"ab", "", "ab", "invalid", "valid", "invalid"},
                                   {true, true, true, true, true, true});
  auto array1 =
      MakeArrowArrayInt32({1, 500, 2, -5, 5, 0}, {true, true, true, true, true, true});
  // expected output
  auto exp_left = MakeArrowArrayUtf8({"b", "", "ab", "id", "valid", ""},
                                     {true, true, true, true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_left, outputs.at(0));
}

TEST_F(TestProjector, TestCrc32) {
  // schema for input fields
  auto field0 = field("f0", arrow::utf8());
  auto schema = arrow::schema({field0});

  // output fields
  auto field_crc = field("crc32", arrow::int64());

  // Build expression
  auto crc_expr = TreeExprBuilder::MakeExpression("crc32", {field0}, field_crc);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {crc_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 3;
  auto array0 = MakeArrowArrayUtf8({"ABC", "", "Hello"}, {true, true, true});
  // expected output
  auto exp_concat = MakeArrowArrayInt64({2743272264, 0, 4157704578}, {true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_concat, outputs.at(0));
}

TEST_F(TestProjector, TestOffset) {
  // schema for input fields
  auto field0 = field("f0", arrow::int32());
  auto field1 = field("f1", arrow::int32());
  auto schema = arrow::schema({field0, field1});

  // output fields
  auto field_sum = field("sum", arrow::int32());

  // Build expression
  auto sum_expr = TreeExprBuilder::MakeExpression("add", {field0, field1}, field_sum);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {sum_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 4;
  auto array0 = MakeArrowArrayInt32({1, 2, 3, 4, 5}, {true, true, true, true, false});
  array0 = array0->Slice(1);
  auto array1 = MakeArrowArrayInt32({5, 6, 7, 8}, {true, false, true, true});
  // expected output
  auto exp_sum = MakeArrowArrayInt32({9, 11, 13}, {false, true, false});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});
  in_batch = in_batch->Slice(1);

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_sum, outputs.at(0));
}

TEST_F(TestProjector, TestByteSubString) {
  // schema for input fields
  auto field0 = field("f0", arrow::binary());
  auto field1 = field("f1", arrow::int32());
  auto field2 = field("f2", arrow::int32());
  auto schema = arrow::schema({field0, field1, field2});

  // output fields
  auto field_byte_substr = field("bytesubstring", arrow::binary());

  // Build expression
  auto byte_substr_expr = TreeExprBuilder::MakeExpression(
      "bytesubstring", {field0, field1, field2}, field_byte_substr);

  std::shared_ptr<Projector> projector;
  auto status =
      Projector::Make(schema, {byte_substr_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 6;
  auto array0 = MakeArrowArrayBinary({"ab", "", "ab", "invalid", "valid", "invalid"},
                                     {true, true, true, true, true, true});
  auto array1 =
      MakeArrowArrayInt32({0, 1, 1, 1, 3, 3}, {true, true, true, true, true, true});
  auto array2 =
      MakeArrowArrayInt32({0, 1, 1, 2, 3, 3}, {true, true, true, true, true, true});
  // expected output
  auto exp_byte_substr = MakeArrowArrayBinary({"", "", "a", "in", "lid", "val"},
                                              {true, true, true, true, true, true});

  // prepare input record batch
  auto in = arrow::RecordBatch::Make(schema, num_records, {array0, array1, array2});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_byte_substr, outputs.at(0));
}

// Test to ensure behaviour of cast functions when the validity is false for an input. The
// function should not run for that input.
TEST_F(TestProjector, TestCastFunction) {
  auto field0 = field("f0", arrow::utf8());
  auto schema = arrow::schema({field0});

  // output fields
  auto res_float4 = field("res_float4", arrow::float32());
  auto res_float8 = field("res_float8", arrow::float64());
  auto res_int4 = field("castINT", arrow::int32());
  auto res_int8 = field("castBIGINT", arrow::int64());

  // Build expression
  auto cast_expr_float4 =
      TreeExprBuilder::MakeExpression("castFLOAT4", {field0}, res_float4);
  auto cast_expr_float8 =
      TreeExprBuilder::MakeExpression("castFLOAT8", {field0}, res_float8);
  auto cast_expr_int4 = TreeExprBuilder::MakeExpression("castINT", {field0}, res_int4);
  auto cast_expr_int8 = TreeExprBuilder::MakeExpression("castBIGINT", {field0}, res_int8);

  std::shared_ptr<Projector> projector;

  //  {cast_expr_float4, cast_expr_float8, cast_expr_int4, cast_expr_int8}
  auto status = Projector::Make(
      schema, {cast_expr_float4, cast_expr_float8, cast_expr_int4, cast_expr_int8},
      TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 4;

  // Last validity is false and the cast functions throw error when input is empty. Should
  // not be evaluated due to addition of NativeFunction::kCanReturnErrors
  auto array0 = MakeArrowArrayUtf8({"1", "2", "3", ""}, {true, true, true, false});
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  auto out_float4 = MakeArrowArrayFloat32({1, 2, 3, 0}, {true, true, true, false});
  auto out_float8 = MakeArrowArrayFloat64({1, 2, 3, 0}, {true, true, true, false});
  auto out_int4 = MakeArrowArrayInt32({1, 2, 3, 0}, {true, true, true, false});
  auto out_int8 = MakeArrowArrayInt64({1, 2, 3, 0}, {true, true, true, false});

  arrow::ArrayVector outputs;

  // Evaluate expression
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  EXPECT_ARROW_ARRAY_EQUALS(out_float4, outputs.at(0));
  EXPECT_ARROW_ARRAY_EQUALS(out_float8, outputs.at(1));
  EXPECT_ARROW_ARRAY_EQUALS(out_int4, outputs.at(2));
  EXPECT_ARROW_ARRAY_EQUALS(out_int8, outputs.at(3));
}

TEST_F(TestProjector, TestSign) {
  // input fields
  auto field1 = field("f1", arrow::int32());
  auto field2 = field("f2", arrow::int64());
  auto field3 = field("f3", arrow::float32());
  auto field4 = field("f4", arrow::float64());

  // schema fields
  auto schema1 = arrow::schema({field1});
  auto schema2 = arrow::schema({field2});
  auto schema3 = arrow::schema({field3});
  auto schema4 = arrow::schema({field4});

  // output fields
  auto field5 = field("sign_int32", arrow::int32());
  auto field6 = field("sign_int64", arrow::int64());
  auto field7 = field("sign_float32", arrow::float32());
  auto field8 = field("sign_float64", arrow::float64());

  // Build expression
  auto sign_int32 = TreeExprBuilder::MakeExpression("sign", {field1}, field5);
  auto sign_int64 = TreeExprBuilder::MakeExpression("sign", {field2}, field6);
  auto sign_float32 = TreeExprBuilder::MakeExpression("sign", {field3}, field7);
  auto sign_float64 = TreeExprBuilder::MakeExpression("sign", {field4}, field8);

  std::shared_ptr<Projector> projector1;

  auto status = Projector::Make(schema1, {sign_int32}, TestConfiguration(), &projector1);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 4;

  auto array1 = MakeArrowArrayInt32({1, 2, 3, 4}, {true, true, true, true});
  auto in_batch1 = arrow::RecordBatch::Make(schema1, num_records, {array1});

  auto out_int32 = MakeArrowArrayInt32({1, 1, 1, 1}, {true, true, true, true});

  arrow::ArrayVector outputs1;

  // Evaluate expression
  status = projector1->Evaluate(*in_batch1, pool_, &outputs1);
  EXPECT_TRUE(status.ok()) << status.message();

  EXPECT_ARROW_ARRAY_EQUALS(out_int32, outputs1.at(0));

  std::shared_ptr<Projector> projector2;

  status = Projector::Make(schema2, {sign_int64}, TestConfiguration(), &projector2);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  auto array2 = MakeArrowArrayInt64({1, 2, 3, 4}, {true, true, true, true});
  auto in_batch2 = arrow::RecordBatch::Make(schema2, num_records, {array2});

  auto out_int64 = MakeArrowArrayInt64({1, 1, 1, 1}, {true, true, true, true});

  arrow::ArrayVector outputs2;

  // Evaluate expression
  status = projector2->Evaluate(*in_batch2, pool_, &outputs2);
  EXPECT_TRUE(status.ok()) << status.message();

  EXPECT_ARROW_ARRAY_EQUALS(out_int64, outputs2.at(0));

  std::shared_ptr<Projector> projector3;

  status = Projector::Make(schema3, {sign_float32}, TestConfiguration(), &projector3);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  auto array3 = MakeArrowArrayFloat32({1.1f, 2.2f, 3.3f, 4.4f}, {true, true, true, true});
  auto in_batch3 = arrow::RecordBatch::Make(schema3, num_records, {array3});

  auto out_float32 =
      MakeArrowArrayFloat32({1.0, 1.0, 1.0, 1.0}, {true, true, true, true});

  arrow::ArrayVector outputs3;

  // Evaluate expression
  status = projector3->Evaluate(*in_batch3, pool_, &outputs3);
  EXPECT_TRUE(status.ok()) << status.message();

  EXPECT_ARROW_ARRAY_EQUALS(out_float32, outputs3.at(0));

  std::shared_ptr<Projector> projector4;

  status = Projector::Make(schema4, {sign_float64}, TestConfiguration(), &projector4);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  auto array4 = MakeArrowArrayFloat64({1.1, 2.2, 3.3, 4.4}, {true, true, true, true});
  auto in_batch4 = arrow::RecordBatch::Make(schema4, num_records, {array4});

  auto out_float64 =
      MakeArrowArrayFloat64({1.0, 1.0, 1.0, 1.0}, {true, true, true, true});

  arrow::ArrayVector outputs4;

  // // Evaluate expression
  status = projector4->Evaluate(*in_batch4, pool_, &outputs4);
  EXPECT_TRUE(status.ok()) << status.message();

  EXPECT_ARROW_ARRAY_EQUALS(out_float64, outputs4.at(0));
}

TEST_F(TestProjector, TestAbsInt32) {
  auto in_field = field("in", arrow::int32());
  auto schema = arrow::schema({in_field});
  auto out_field = field("out", arrow::int32());
  auto abs = TreeExprBuilder::MakeExpression("abs", {in_field}, out_field);

  std::shared_ptr<Projector> projector;
  ARROW_EXPECT_OK(Projector::Make(schema, {abs}, TestConfiguration(), &projector));

  int num_records = 4;
  auto array = MakeArrowArrayInt32({-1, 2, -3, 4}, {true, true, true, true});
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array});
  auto out = MakeArrowArrayInt32({1, 2, 3, 4}, {true, true, true, true});

  arrow::ArrayVector outs;

  ARROW_EXPECT_OK(projector->Evaluate(*in_batch, pool_, &outs));
  EXPECT_ARROW_ARRAY_EQUALS(out, outs.at(0));
}

TEST_F(TestProjector, TestAbsInt64) {
  auto in_field = field("in", arrow::int64());
  auto schema = arrow::schema({in_field});
  auto out_field = field("out", arrow::int64());
  auto abs = TreeExprBuilder::MakeExpression("abs", {in_field}, out_field);

  std::shared_ptr<Projector> projector;
  ARROW_EXPECT_OK(Projector::Make(schema, {abs}, TestConfiguration(), &projector));

  int num_records = 4;
  auto array = MakeArrowArrayInt64({1, -2, 3, -4}, {true, true, true, true});
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array});
  auto out = MakeArrowArrayInt64({1, 2, 3, 4}, {true, true, true, true});

  arrow::ArrayVector outs;

  ARROW_EXPECT_OK(projector->Evaluate(*in_batch, pool_, &outs));
  EXPECT_ARROW_ARRAY_EQUALS(out, outs.at(0));
}

TEST_F(TestProjector, TestAbsFloat32) {
  auto in_field = field("in", arrow::float32());
  auto schema = arrow::schema({in_field});
  auto out_field = field("out", arrow::float32());
  auto abs = TreeExprBuilder::MakeExpression("abs", {in_field}, out_field);

  std::shared_ptr<Projector> projector;
  ARROW_EXPECT_OK(Projector::Make(schema, {abs}, TestConfiguration(), &projector));

  int num_records = 4;
  auto array =
      MakeArrowArrayFloat32({1.1f, -2.2f, 3.3f, -4.4f}, {true, true, true, true});
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array});
  auto out = MakeArrowArrayFloat32({1.1f, 2.2f, 3.3f, 4.4f}, {true, true, true, true});

  arrow::ArrayVector outs;

  ARROW_EXPECT_OK(projector->Evaluate(*in_batch, pool_, &outs));
  EXPECT_ARROW_ARRAY_EQUALS(out, outs.at(0));
}

TEST_F(TestProjector, TestAbsFloat64) {
  auto in_field = field("in", arrow::float64());
  auto schema = arrow::schema({in_field});
  auto out_field = field("out", arrow::float64());
  auto abs = TreeExprBuilder::MakeExpression("abs", {in_field}, out_field);

  std::shared_ptr<Projector> projector;
  ARROW_EXPECT_OK(Projector::Make(schema, {abs}, TestConfiguration(), &projector));

  int num_records = 4;
  auto array = MakeArrowArrayFloat64({1.1, -2.2, 3.3, -4.4}, {true, true, true, true});
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array});
  auto out = MakeArrowArrayFloat64({1.1, 2.2, 3.3, 4.4}, {true, true, true, true});

  arrow::ArrayVector outs;

  ARROW_EXPECT_OK(projector->Evaluate(*in_batch, pool_, &outs));
  EXPECT_ARROW_ARRAY_EQUALS(out, outs.at(0));
}

TEST_F(TestProjector, TestCeiling) {
  // input fields
  auto field1 = field("f1", arrow::float32());
  auto field2 = field("f2", arrow::float64());

  // schema fields
  auto schema1 = arrow::schema({field1});
  auto schema2 = arrow::schema({field2});

  // output fields
  auto field3 = field("ceiling_float32", arrow::float32());
  auto field4 = field("ceiling_float64", arrow::float64());

  // Build expression
  auto ceiling_float32 = TreeExprBuilder::MakeExpression("ceiling", {field1}, field3);
  auto ceiling_float64 = TreeExprBuilder::MakeExpression("ceiling", {field2}, field4);

  // Create a row-batch with some sample data
  int num_records = 4;

  std::shared_ptr<Projector> projector1;

  auto status =
      Projector::Make(schema1, {ceiling_float32}, TestConfiguration(), &projector1);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  auto array1 = MakeArrowArrayFloat32({1.1f, 2.2f, 3.3f, 4.4f}, {true, true, true, true});
  auto in_batch1 = arrow::RecordBatch::Make(schema1, num_records, {array1});

  auto out_float32 =
      MakeArrowArrayFloat32({2.0f, 3.0f, 4.0f, 5.0f}, {true, true, true, true});

  arrow::ArrayVector outputs1;

  // Evaluate expression
  status = projector1->Evaluate(*in_batch1, pool_, &outputs1);
  EXPECT_TRUE(status.ok()) << status.message();

  EXPECT_ARROW_ARRAY_EQUALS(out_float32, outputs1.at(0));

  std::shared_ptr<Projector> projector2;

  status = Projector::Make(schema2, {ceiling_float64}, TestConfiguration(), &projector2);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  auto array2 = MakeArrowArrayFloat64({1.1, 2.2, 3.3, 4.4}, {true, true, true, true});
  auto in_batch2 = arrow::RecordBatch::Make(schema2, num_records, {array2});

  auto out_float64 =
      MakeArrowArrayFloat64({2.0, 3.0, 4.0, 5.0}, {true, true, true, true});

  arrow::ArrayVector outputs2;

  // Evaluate expression
  status = projector2->Evaluate(*in_batch2, pool_, &outputs2);
  EXPECT_TRUE(status.ok()) << status.message();

  EXPECT_ARROW_ARRAY_EQUALS(out_float64, outputs2.at(0));
}

TEST_F(TestProjector, TestFloor) {
  // input fields
  auto field1 = field("f1", arrow::float32());
  auto field2 = field("f2", arrow::float64());

  // schema fields
  auto schema1 = arrow::schema({field1});
  auto schema2 = arrow::schema({field2});

  // output fields
  auto field3 = field("floor_float32", arrow::float32());
  auto field4 = field("floor_float64", arrow::float64());

  // Build expression
  auto floor_float32 = TreeExprBuilder::MakeExpression("floor", {field1}, field3);
  auto floor_float64 = TreeExprBuilder::MakeExpression("floor", {field2}, field4);

  // Create a row-batch with some sample data
  int num_records = 4;

  std::shared_ptr<Projector> projector1;

  auto status =
      Projector::Make(schema1, {floor_float32}, TestConfiguration(), &projector1);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  auto array1 = MakeArrowArrayFloat32({1.1f, 2.2f, 3.3f, 4.4f}, {true, true, true, true});
  auto in_batch1 = arrow::RecordBatch::Make(schema1, num_records, {array1});

  auto out_float32 =
      MakeArrowArrayFloat32({1.0f, 2.0f, 3.0f, 4.0f}, {true, true, true, true});

  arrow::ArrayVector outputs1;

  // Evaluate expression
  status = projector1->Evaluate(*in_batch1, pool_, &outputs1);
  EXPECT_TRUE(status.ok()) << status.message();

  EXPECT_ARROW_ARRAY_EQUALS(out_float32, outputs1.at(0));

  std::shared_ptr<Projector> projector2;

  status = Projector::Make(schema2, {floor_float64}, TestConfiguration(), &projector2);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  auto array2 = MakeArrowArrayFloat64({1.1, 2.2, 3.3, 4.4}, {true, true, true, true});
  auto in_batch2 = arrow::RecordBatch::Make(schema2, num_records, {array2});

  auto out_float64 =
      MakeArrowArrayFloat64({1.0, 2.0, 3.0, 4.0}, {true, true, true, true});

  arrow::ArrayVector outputs2;

  // Evaluate expression
  status = projector2->Evaluate(*in_batch2, pool_, &outputs2);
  EXPECT_TRUE(status.ok()) << status.message();

  EXPECT_ARROW_ARRAY_EQUALS(out_float64, outputs2.at(0));
}

TEST_F(TestProjector, TestCastBitFunction) {
  auto field0 = field("f0", arrow::utf8());
  auto schema = arrow::schema({field0});

  // output fields
  auto res_bit = field("res_bit", arrow::boolean());

  // Build expression
  auto cast_bit = TreeExprBuilder::MakeExpression("castBIT", {field0}, res_bit);

  std::shared_ptr<Projector> projector;

  auto status = Projector::Make(schema, {cast_bit}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 4;
  auto arr = MakeArrowArrayUtf8({"1", "true", "false", "0"}, {true, true, true, true});
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {arr});

  auto out = MakeArrowArrayBool({true, true, false, false}, {true, true, true, true});

  arrow::ArrayVector outputs;

  // Evaluate expression
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  EXPECT_ARROW_ARRAY_EQUALS(out, outputs.at(0));
}

// Test to ensure behaviour of cast functions when the validity is false for an input. The
// function should not run for that input.
TEST_F(TestProjector, TestCastVarbinaryFunction) {
  auto field0 = field("f0", arrow::binary());
  auto schema = arrow::schema({field0});

  // output fields
  auto res_int4 = field("res_int4", arrow::int32());
  auto res_int8 = field("res_int8", arrow::int64());
  auto res_float4 = field("res_float4", arrow::float32());
  auto res_float8 = field("res_float8", arrow::float64());

  // Build expression
  auto cast_expr_int4 = TreeExprBuilder::MakeExpression("castINT", {field0}, res_int4);
  auto cast_expr_int8 = TreeExprBuilder::MakeExpression("castBIGINT", {field0}, res_int8);
  auto cast_expr_float4 =
      TreeExprBuilder::MakeExpression("castFLOAT4", {field0}, res_float4);
  auto cast_expr_float8 =
      TreeExprBuilder::MakeExpression("castFLOAT8", {field0}, res_float8);

  std::shared_ptr<Projector> projector;

  //  {cast_expr_float4, cast_expr_float8, cast_expr_int4, cast_expr_int8}
  auto status = Projector::Make(
      schema, {cast_expr_int4, cast_expr_int8, cast_expr_float4, cast_expr_float8},
      TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 4;

  // Last validity is false and the cast functions throw error when input is empty. Should
  // not be evaluated due to addition of NativeFunction::kCanReturnErrors
  auto array0 =
      MakeArrowArrayBinary({"37", "-99999", "99999", "4"}, {true, true, true, false});
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  auto out_int4 = MakeArrowArrayInt32({37, -99999, 99999, 0}, {true, true, true, false});
  auto out_int8 = MakeArrowArrayInt64({37, -99999, 99999, 0}, {true, true, true, false});
  auto out_float4 =
      MakeArrowArrayFloat32({37, -99999, 99999, 0}, {true, true, true, false});
  auto out_float8 =
      MakeArrowArrayFloat64({37, -99999, 99999, 0}, {true, true, true, false});

  arrow::ArrayVector outputs;

  // Evaluate expression
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  EXPECT_ARROW_ARRAY_EQUALS(out_int4, outputs.at(0));
  EXPECT_ARROW_ARRAY_EQUALS(out_int8, outputs.at(1));
  EXPECT_ARROW_ARRAY_EQUALS(out_float4, outputs.at(2));
  EXPECT_ARROW_ARRAY_EQUALS(out_float8, outputs.at(3));
}

TEST_F(TestProjector, TestToDate) {
  // schema for input fields
  auto field0 = field("f0", arrow::utf8());
  auto field_node = std::make_shared<FieldNode>(field0);
  auto schema = arrow::schema({field0});

  // output fields
  auto field_result = field("res", arrow::date64());

  auto pattern_node = std::make_shared<LiteralNode>(
      arrow::utf8(), LiteralHolder(std::string("YYYY-MM-DD")), false);

  // Build expression
  auto fn_node = TreeExprBuilder::MakeFunction("to_date", {field_node, pattern_node},
                                               arrow::date64());
  auto expr = TreeExprBuilder::MakeExpression(fn_node, field_result);

  // Build a projector for the expressions.
  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 3;
  auto array0 =
      MakeArrowArrayUtf8({"1986-12-01", "2012-12-01", "invalid"}, {true, true, false});
  // expected output
  auto exp = MakeArrowArrayDate64({533779200000, 1354320000000, 0}, {true, true, false});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp, outputs.at(0));
}

// ARROW-11617
TEST_F(TestProjector, TestIfElseOpt) {
  // schema for input
  auto field0 = field("f0", int32());
  auto field1 = field("f1", int32());
  auto field2 = field("f2", int32());
  auto schema = arrow::schema({field0, field1, field2});

  auto f0 = std::make_shared<FieldNode>(field0);
  auto f1 = std::make_shared<FieldNode>(field1);
  auto f2 = std::make_shared<FieldNode>(field2);

  // output fields
  auto field_result = field("out", int32());

  // Expr - (f0, f1 - null; f2 non null)
  //
  // if (is not null(f0))
  // then f0
  // else add((
  //    if (is not null (f1))
  //    then f1
  //    else f2
  //  ), f1)

  auto cond_node_inner = TreeExprBuilder::MakeFunction("isnotnull", {f1}, boolean());
  auto if_node_inner = TreeExprBuilder::MakeIf(cond_node_inner, f1, f2, int32());

  auto cond_node_outer = TreeExprBuilder::MakeFunction("isnotnull", {f0}, boolean());
  auto else_node_outer =
      TreeExprBuilder::MakeFunction("add", {if_node_inner, f1}, int32());

  auto if_node_outer =
      TreeExprBuilder::MakeIf(cond_node_outer, f1, else_node_outer, int32());
  auto expr = TreeExprBuilder::MakeExpression(if_node_outer, field_result);

  // Build a projector for the expressions.
  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 1;
  auto array0 = MakeArrowArrayInt32({0}, {false});
  auto array1 = MakeArrowArrayInt32({0}, {false});
  auto array2 = MakeArrowArrayInt32({99}, {true});
  // expected output
  auto exp = MakeArrowArrayInt32({0}, {false});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1, array2});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp, outputs.at(0));
}

TEST_F(TestProjector, TestRepeat) {
  // schema for input fields
  auto field0 = field("f0", arrow::utf8());
  auto field1 = field("f1", arrow::int32());
  auto schema = arrow::schema({field0, field1});

  // output fields
  auto field_repeat = field("repeat", arrow::utf8());

  // Build expression
  auto repeat_expr =
      TreeExprBuilder::MakeExpression("repeat", {field0, field1}, field_repeat);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {repeat_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 5;
  auto array0 =
      MakeArrowArrayUtf8({"ab", "a", "car", "valid", ""}, {true, true, true, true, true});
  auto array1 = MakeArrowArrayInt32({2, 1, 3, 2, 10}, {true, true, true, true, true});
  // expected output
  auto exp_repeat = MakeArrowArrayUtf8({"abab", "a", "carcarcar", "validvalid", ""},
                                       {true, true, true, true, true});

  // prepare input record batch
  auto in = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_repeat, outputs.at(0));
}

TEST_F(TestProjector, TestLpad) {
  // schema for input fields
  auto field0 = field("f0", arrow::utf8());
  auto field1 = field("f1", arrow::int32());
  auto field2 = field("f2", arrow::utf8());
  auto schema = arrow::schema({field0, field1, field2});

  // output fields
  auto field_lpad = field("lpad", arrow::utf8());

  // Build expression
  auto lpad_expr =
      TreeExprBuilder::MakeExpression("lpad", {field0, field1, field2}, field_lpad);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {lpad_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 7;
  auto array0 = MakeArrowArrayUtf8({"ab", "a", "ab", "invalid", "valid", "invalid", ""},
                                   {true, true, true, true, true, true, true});
  auto array1 = MakeArrowArrayInt32({1, 5, 3, 12, 0, 2, 10},
                                    {true, true, true, true, true, true, true});
  auto array2 = MakeArrowArrayUtf8({"z", "z", "c", "valid", "invalid", "invalid", ""},
                                   {true, true, true, true, true, true, true});
  // expected output
  auto exp_lpad = MakeArrowArrayUtf8({"a", "zzzza", "cab", "validinvalid", "", "in", ""},
                                     {true, true, true, true, true, true, true});

  // prepare input record batch
  auto in = arrow::RecordBatch::Make(schema, num_records, {array0, array1, array2});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_lpad, outputs.at(0));
}

TEST_F(TestProjector, TestRpad) {
  // schema for input fields
  auto field0 = field("f0", arrow::utf8());
  auto field1 = field("f1", arrow::int32());
  auto field2 = field("f2", arrow::utf8());
  auto schema = arrow::schema({field0, field1, field2});

  // output fields
  auto field_rpad = field("rpad", arrow::utf8());

  // Build expression
  auto rpad_expr =
      TreeExprBuilder::MakeExpression("rpad", {field0, field1, field2}, field_rpad);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {rpad_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 7;
  auto array0 = MakeArrowArrayUtf8({"ab", "a", "ab", "invalid", "valid", "invalid", ""},
                                   {true, true, true, true, true, true, true});
  auto array1 = MakeArrowArrayInt32({1, 5, 3, 12, 0, 2, 10},
                                    {true, true, true, true, true, true, true});
  auto array2 = MakeArrowArrayUtf8({"z", "z", "c", "valid", "invalid", "invalid", ""},
                                   {true, true, true, true, true, true, true});
  // expected output
  auto exp_rpad = MakeArrowArrayUtf8({"a", "azzzz", "abc", "invalidvalid", "", "in", ""},
                                     {true, true, true, true, true, true, true});

  // prepare input record batch
  auto in = arrow::RecordBatch::Make(schema, num_records, {array0, array1, array2});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_rpad, outputs.at(0));
}

TEST_F(TestProjector, TestBinRepresentation) {
  // schema for input fields
  auto field0 = field("f0", arrow::int64());
  auto schema = arrow::schema({field0});

  // output fields
  auto field_result = field("bin", arrow::utf8());

  // Build expression
  auto myexpr = TreeExprBuilder::MakeExpression("bin", {field0}, field_result);

  // Build a projector for the expressions.
  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {myexpr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 3;
  auto array0 = MakeArrowArrayInt64({7, -28550, 58117}, {true, true, true});
  // expected output
  auto exp = MakeArrowArrayUtf8(
      {"111", "1111111111111111111111111111111111111111111111111001000001111010",
       "1110001100000101"},
      {true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp, outputs.at(0));
}

TEST_F(TestProjector, TestBigIntCastFunction) {
  // input fields
  auto field0 = field("f0", arrow::float32());
  auto field1 = field("f1", arrow::float64());
  auto field2 = field("f2", arrow::day_time_interval());
  auto field3 = field("f3", arrow::month_interval());
  auto schema = arrow::schema({field0, field1, field2, field3});

  // output fields
  auto res_int64 = field("res", arrow::int64());

  // Build expression
  auto cast_expr_float4 =
      TreeExprBuilder::MakeExpression("castBIGINT", {field0}, res_int64);
  auto cast_expr_float8 =
      TreeExprBuilder::MakeExpression("castBIGINT", {field1}, res_int64);
  auto cast_expr_day_interval =
      TreeExprBuilder::MakeExpression("castBIGINT", {field2}, res_int64);
  auto cast_expr_year_interval =
      TreeExprBuilder::MakeExpression("castBIGINT", {field3}, res_int64);

  std::shared_ptr<Projector> projector;

  //  {cast_expr_float4, cast_expr_float8, cast_expr_day_interval,
  //  cast_expr_year_interval}
  auto status = Projector::Make(schema,
                                {cast_expr_float4, cast_expr_float8,
                                 cast_expr_day_interval, cast_expr_year_interval},
                                TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 4;

  // Last validity is false and the cast functions throw error when input is empty. Should
  // not be evaluated due to addition of NativeFunction::kCanReturnErrors
  auto array0 =
      MakeArrowArrayFloat32({6.6f, -6.6f, 9.999999f, 0}, {true, true, true, false});
  auto array1 =
      MakeArrowArrayFloat64({6.6, -6.6, 9.99999999999, 0}, {true, true, true, false});
  auto array2 = MakeArrowArrayInt64({100, 25, -0, 0}, {true, true, true, false});
  auto array3 = MakeArrowArrayInt32({25, -25, -0, 0}, {true, true, true, false});
  auto in_batch =
      arrow::RecordBatch::Make(schema, num_records, {array0, array1, array2, array3});

  auto out_float4 = MakeArrowArrayInt64({7, -7, 10, 0}, {true, true, true, false});
  auto out_float8 = MakeArrowArrayInt64({7, -7, 10, 0}, {true, true, true, false});
  auto out_days_interval =
      MakeArrowArrayInt64({8640000000, 2160000000, 0, 0}, {true, true, true, false});
  auto out_year_interval = MakeArrowArrayInt64({2, -2, 0, 0}, {true, true, true, false});

  arrow::ArrayVector outputs;

  // Evaluate expression
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  EXPECT_ARROW_ARRAY_EQUALS(out_float4, outputs.at(0));
  EXPECT_ARROW_ARRAY_EQUALS(out_float8, outputs.at(1));
  EXPECT_ARROW_ARRAY_EQUALS(out_days_interval, outputs.at(2));
  EXPECT_ARROW_ARRAY_EQUALS(out_year_interval, outputs.at(3));
}

TEST_F(TestProjector, TestIntCastFunction) {
  // input fields
  auto field0 = field("f0", arrow::float32());
  auto field1 = field("f1", arrow::float64());
  auto field2 = field("f2", arrow::month_interval());
  auto schema = arrow::schema({field0, field1, field2});

  // output fields
  auto res_int32 = field("res", arrow::int32());

  // Build expression
  auto cast_expr_float4 = TreeExprBuilder::MakeExpression("castINT", {field0}, res_int32);
  auto cast_expr_float8 = TreeExprBuilder::MakeExpression("castINT", {field1}, res_int32);
  auto cast_expr_year_interval =
      TreeExprBuilder::MakeExpression("castINT", {field2}, res_int32);

  std::shared_ptr<Projector> projector;

  //  {cast_expr_float4, cast_expr_float8, cast_expr_day_interval,
  //  cast_expr_year_interval}
  auto status = Projector::Make(
      schema, {cast_expr_float4, cast_expr_float8, cast_expr_year_interval},
      TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 4;

  // Last validity is false and the cast functions throw error when input is empty. Should
  // not be evaluated due to addition of NativeFunction::kCanReturnErrors
  auto array0 =
      MakeArrowArrayFloat32({6.6f, -6.6f, 9.999999f, 0}, {true, true, true, false});
  auto array1 =
      MakeArrowArrayFloat64({6.6, -6.6, 9.99999999999, 0}, {true, true, true, false});
  auto array2 = MakeArrowArrayInt32({25, -25, -0, 0}, {true, true, true, false});
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1, array2});

  auto out_float4 = MakeArrowArrayInt32({7, -7, 10, 0}, {true, true, true, false});
  auto out_float8 = MakeArrowArrayInt32({7, -7, 10, 0}, {true, true, true, false});
  auto out_year_interval = MakeArrowArrayInt32({2, -2, 0, 0}, {true, true, true, false});

  arrow::ArrayVector outputs;

  // Evaluate expression
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  EXPECT_ARROW_ARRAY_EQUALS(out_float4, outputs.at(0));
  EXPECT_ARROW_ARRAY_EQUALS(out_float8, outputs.at(1));
  EXPECT_ARROW_ARRAY_EQUALS(out_year_interval, outputs.at(2));
}

TEST_F(TestProjector, TestCastNullableIntYearInterval) {
  // input fields
  auto field1 = field("f1", arrow::month_interval());
  auto schema = arrow::schema({field1});

  // output fields
  auto res_int32 = field("res", arrow::int32());
  auto res_int64 = field("res", arrow::int64());

  // Build expression
  auto cast_expr_int32 =
      TreeExprBuilder::MakeExpression("castNULLABLEINT", {field1}, res_int32);
  auto cast_expr_int64 =
      TreeExprBuilder::MakeExpression("castNULLABLEBIGINT", {field1}, res_int64);

  std::shared_ptr<Projector> projector;

  //  {cast_expr_int32, cast_expr_int64, cast_expr_day_interval,
  //  cast_expr_year_interval}
  auto status = Projector::Make(schema, {cast_expr_int32, cast_expr_int64},
                                TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 4;

  // Last validity is false and the cast functions throw error when input is empty. Should
  // not be evaluated due to addition of NativeFunction::kCanReturnErrors
  auto array0 = MakeArrowArrayInt32({12, -24, -0, 0}, {true, true, true, false});
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  auto out_int32 = MakeArrowArrayInt32({1, -2, -0, 0}, {true, true, true, false});
  auto out_int64 = MakeArrowArrayInt64({1, -2, -0, 0}, {true, true, true, false});

  arrow::ArrayVector outputs;

  // Evaluate expression
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  EXPECT_ARROW_ARRAY_EQUALS(out_int32, outputs.at(0));
  EXPECT_ARROW_ARRAY_EQUALS(out_int64, outputs.at(1));
}

TEST_F(TestProjector, TestDayOfMonth) {
  // schema for input fields
  auto field0 = field("f0", arrow::date64());
  auto schema = arrow::schema({field0});

  // output fields
  auto field_result = field("day", arrow::int64());

  // Build expression
  auto myexpr = TreeExprBuilder::MakeExpression("dayofmonth", {field0}, field_result);

  // Build a projector for the expressions.
  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {myexpr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 5;
  auto array0 = MakeArrowArrayDate64(
      {1635156000000, 967947300000, 414148810000, -1575124790000, -1575124790000},
      {true, true, true, true, false});
  // expected output
  auto exp = MakeArrowArrayInt64({25, 3, 15, 2, 0}, {true, true, true, true, false});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp, outputs.at(0));
}

TEST_F(TestProjector, TestQuarter) {
  // input fields
  // schema for input fields
  auto field0 = field("f0", arrow::date64());
  auto schema = arrow::schema({field0});

  // output fields
  auto field_result = field("quarter", arrow::int64());

  // Build expression
  auto myexpr = TreeExprBuilder::MakeExpression("quarter", {field0}, field_result);

  // Build a projector for the expressions.
  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {myexpr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 4;
  auto array0 =
      MakeArrowArrayDate64({1604293200000, 1409648400000, 921783012000, 1338369900000},
                           {true, true, true, true});
  // expected output
  auto exp = MakeArrowArrayInt64({4, 3, 1, 2}, {true, true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp, outputs.at(0));
}

TEST_F(TestProjector, TestBround) {
  // schema for input fields
  auto field0 = field("f0", arrow::float64());

  auto schema_bround = arrow::schema({field0});

  // output fields
  auto field_bround = field("bround", arrow::float64());

  // Build expression
  auto bround_expr = TreeExprBuilder::MakeExpression("bround", {field0}, field_bround);

  std::shared_ptr<Projector> projector;
  auto status =
      Projector::Make(schema_bround, {bround_expr}, TestConfiguration(), &projector);

  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 4;
  auto array0 =
      MakeArrowArrayFloat64({0.0, 2.5, -3.5, 1.499999}, {true, true, true, true});
  // expected output
  auto exp_bround = MakeArrowArrayFloat64({0, 2, -4, 1}, {true, true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema_bround, num_records, {array0});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_bround, outputs.at(0));
}

TEST_F(TestProjector, TestConcatWsFunction) {
  auto field0 = field("f0", arrow::utf8());
  auto field1 = field("f1", arrow::utf8());
  auto field2 = field("f2", arrow::utf8());

  auto schema0 = arrow::schema({field0, field1, field2});

  // output fields
  auto out_field0 = field("out_field0", arrow::utf8());

  // Build expression
  auto concat_ws_expr0 =
      TreeExprBuilder::MakeExpression("concat_ws", {field0, field1, field2}, out_field0);

  std::shared_ptr<Projector> projector1;

  auto status =
      Projector::Make(schema0, {concat_ws_expr0}, TestConfiguration(), &projector1);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 7;

  auto array0 = MakeArrowArrayUtf8({"-", "<>", "jllkjsdhfg", "uiuikjk", "", "", "-"},
                                   {true, true, true, true, false, true, true});
  auto array1 = MakeArrowArrayUtf8({"john", "hello", "P18582D", "", "", "", ""},
                                   {true, true, true, false, false, false, true});
  auto array2 = MakeArrowArrayUtf8({"doe", "world", "|", "|", "|", "", "hello"},
                                   {true, true, true, true, true, false, true});
  auto in_batch0 =
      arrow::RecordBatch::Make(schema0, num_records, {array0, array1, array2});

  auto expected_out0 = MakeArrowArrayUtf8(
      {"john-doe", "hello<>world", "P18582Djllkjsdhfg|", "|", "", "", "-hello"},
      {true, true, true, true, false, true, true});

  arrow::ArrayVector outputs;

  // Evaluate expression
  status = projector1->Evaluate(*in_batch0, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  EXPECT_ARROW_ARRAY_EQUALS(expected_out0, outputs.at(0));
}

TEST_F(TestProjector, TestEltFunction) {
  auto field0 = field("f0", arrow::int32());
  auto field1 = field("f1", arrow::utf8());
  auto field2 = field("f2", arrow::utf8());

  auto schema = arrow::schema({field0, field1, field2});

  // output fields
  auto out_field = field("out", arrow::utf8());

  // Build expression
  auto elt_expr =
      TreeExprBuilder::MakeExpression("elt", {field0, field1, field2}, out_field);

  std::shared_ptr<Projector> projector0;
  auto status = Projector::Make(schema, {elt_expr}, TestConfiguration(), &projector0);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 4;

  auto array0 = MakeArrowArrayInt32({1, 2, 2, 1}, {true, true, true, true});
  auto array1 =
      MakeArrowArrayUtf8({"john", "bigger", "goodbye", "hi"}, {true, true, true, true});
  auto array2 =
      MakeArrowArrayUtf8({"doe", "world", "world", "yeah"}, {true, true, true, true});
  auto in_batch0 =
      arrow::RecordBatch::Make(schema, num_records, {array0, array1, array2});

  auto expected_out0 =
      MakeArrowArrayUtf8({"john", "world", "world", "hi"}, {true, true, true, true});

  arrow::ArrayVector outputs;

  // Evaluate expression
  status = projector0->Evaluate(*in_batch0, pool_, &outputs);
  EXPECT_TRUE(status.ok());
  EXPECT_ARROW_ARRAY_EQUALS(expected_out0, outputs.at(0));

  std::shared_ptr<Projector> projector1;
  status = Projector::Make(schema, {elt_expr}, TestConfiguration(), &projector1);

  auto array3 = MakeArrowArrayInt32({1, 1, 1, 1}, {true, true, true, true});
  auto array4 =
      MakeArrowArrayUtf8({"inconsequential", "insignificant", "welcome", "dependencies"},
                         {true, true, true, true});
  auto array5 =
      MakeArrowArrayUtf8({"wrong", "tiny", "hi", "deps"}, {true, true, true, true});
  auto in_batch1 =
      arrow::RecordBatch::Make(schema, num_records, {array3, array4, array5});

  auto expected_out1 =
      MakeArrowArrayUtf8({"inconsequential", "insignificant", "welcome", "dependencies"},
                         {true, true, true, true});

  arrow::ArrayVector outputs1;

  status = projector1->Evaluate(*in_batch1, pool_, &outputs1);
  EXPECT_TRUE(status.ok());
  EXPECT_ARROW_ARRAY_EQUALS(expected_out1, outputs1.at(0));

  std::shared_ptr<Projector> projector2;
  status = Projector::Make(schema, {elt_expr}, TestConfiguration(), &projector2);

  auto array6 = MakeArrowArrayInt32({2, 2, 2, 2}, {true, true, true, true});
  auto array7 =
      MakeArrowArrayUtf8({"inconsequential", "insignificant", "welcome", "dependencies"},
                         {true, true, true, true});
  auto array8 =
      MakeArrowArrayUtf8({"wrong", "tiny", "hi", "deps"}, {true, true, true, true});
  auto in_batch2 =
      arrow::RecordBatch::Make(schema, num_records, {array6, array7, array8});

  auto expected_out2 =
      MakeArrowArrayUtf8({"wrong", "tiny", "hi", "deps"}, {true, true, true, true});

  arrow::ArrayVector outputs2;
  status = projector2->Evaluate(*in_batch2, pool_, &outputs2);
  EXPECT_TRUE(status.ok());
  EXPECT_ARROW_ARRAY_EQUALS(expected_out2, outputs2.at(0));
}

TEST_F(TestProjector, TestConcatFromHex) {
  // schema for input fields
  auto field0 = field("f0", arrow::utf8());
  auto schema = arrow::schema({field0});

  // output fields
  auto field_from_hex = field("fromhex", arrow::binary());

  // Build expression
  auto from_hex_exp =
      TreeExprBuilder::MakeExpression("from_hex", {field0}, field_from_hex);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {from_hex_exp}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 8;
  auto array0 = MakeArrowArrayUtf8({"414243", "", "41", "4f4D", "6f6d", "4f",
                                    "egular courts above th", "lites. fluffily even de"},
                                   {true, true, true, true, true, true, true, true});
  // expected output
  auto exp_from_hex =
      MakeArrowArrayBinary({"ABC", "", "A", "OM", "om", "O", "", ""},
                           {true, true, true, true, true, true, false, false});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);

  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_from_hex, outputs.at(0));
}

TEST_F(TestProjector, TestToHex) {
  // schema for input fields
  auto field_a = field("a", arrow::binary());
  auto field_b = field("b", arrow::int64());
  auto schema = arrow::schema({field_a, field_b});

  // output fields
  auto res_1 = field("res1", arrow::utf8());
  auto res_2 = field("res2", arrow::utf8());

  auto node_a = TreeExprBuilder::MakeField(field_a);
  auto to_hex = TreeExprBuilder::MakeFunction("to_hex", {node_a}, arrow::utf8());
  auto expr_1 = TreeExprBuilder::MakeExpression(to_hex, res_1);

  auto node_b = TreeExprBuilder::MakeField(field_b);
  auto to_hex_numerical =
      TreeExprBuilder::MakeFunction("to_hex", {node_b}, arrow::utf8());
  auto expr_2 = TreeExprBuilder::MakeExpression(to_hex_numerical, res_2);

  // Build a projector for the expressions.
  std::shared_ptr<Projector> projector;
  auto status =
      Projector::Make(schema, {expr_1, expr_2}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 5;
  auto array_a =
      MakeArrowArrayBinary({{0x66, 0x6F, 0x6F},
                            {0x74, 0x65, 0x73, 0x74, 0x20, 0x73, 0x70, 0x61, 0x63, 0x65},
                            {0x74, 0x65, 0x73, 0x74, 0x20, 0x4E, 0x55, 0x4D, 0x4A, 0x6F},
                            {0x5B, 0x5D, 0x5B, 0x5B, 0x73, 0x64},
                            {}},
                           {true, true, true, true, false});

  auto array_b = MakeArrowArrayInt64({6713199, 499918271520, -1, 1, 52323},
                                     {true, true, true, true, false});

  // expected output
  auto exp = MakeArrowArrayUtf8(
      {"666F6F", "74657374207370616365", "74657374204E554D4A6F", "5B5D5B5B7364", ""},
      {true, true, true, true, false});

  auto exp_numerical =
      MakeArrowArrayUtf8({"666F6F", "7465737420", "FFFFFFFFFFFFFFFF", "1", ""},
                         {true, true, true, true, false});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array_a, array_b});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp, outputs.at(0));
  EXPECT_ARROW_ARRAY_EQUALS(exp_numerical, outputs.at(1));
}

TEST_F(TestProjector, TestAesEncryptDecrypt) {
  auto field0 = field("f0", arrow::utf8());
  auto field1 = field("f1", arrow::utf8());
  auto schema = arrow::schema({field0, field1});

  auto cypher_res = field("cypher", arrow::utf8());
  auto plain_res = field("plain", arrow::utf8());

  auto encrypt_expr =
      TreeExprBuilder::MakeExpression("aes_encrypt", {field0, field1}, cypher_res);
  auto decrypt_expr =
      TreeExprBuilder::MakeExpression("aes_decrypt", {field0, field1}, plain_res);

  std::shared_ptr<Projector> projector_en;
  ASSERT_OK(Projector::Make(schema, {encrypt_expr}, TestConfiguration(), &projector_en));

  int num_records = 3;

  const char* key_16_bytes = "12345678abcdefgh";
  const char* key_24_bytes = "12345678abcdefgh12345678";
  const char* key_32_bytes = "12345678abcdefgh12345678abcdefgh";

  auto array_data =
      MakeArrowArrayUtf8({"abc", "some words", "to be encrypted"}, {true, true, true});
  auto array_key =
      MakeArrowArrayUtf8({key_16_bytes, key_24_bytes, key_32_bytes}, {true, true, true});

  auto array_holder_en = MakeArrowArrayUtf8({"", "", ""}, {true, true, true});

  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array_data, array_key});

  // Evaluate expression
  arrow::ArrayVector outputs_en;
  ASSERT_OK(projector_en->Evaluate(*in_batch, pool_, &outputs_en));

  std::shared_ptr<Projector> projector_de;
  ASSERT_OK(Projector::Make(schema, {decrypt_expr}, TestConfiguration(), &projector_de));

  array_holder_en = outputs_en.at(0);

  auto in_batch_de =
      arrow::RecordBatch::Make(schema, num_records, {array_holder_en, array_key});

  arrow::ArrayVector outputs_de;
  ASSERT_OK(projector_de->Evaluate(*in_batch_de, pool_, &outputs_de));
  EXPECT_ARROW_ARRAY_EQUALS(array_data, outputs_de.at(0));
}

TEST_F(TestProjector, TestMaskFirstMaskLastN) {
  // schema for input fields
  auto field0 = field("f0", arrow::utf8());
  auto field1 = field("f1", int32());
  auto schema = arrow::schema({field0, field1});

  // output fields
  auto res_mask_first_n = field("output", arrow::utf8());
  auto res_mask_last_n = field("output", arrow::utf8());

  // Build expression
  auto expr_mask_first_n =
      TreeExprBuilder::MakeExpression("mask_first_n", {field0, field1}, res_mask_first_n);
  auto expr_mask_last_n =
      TreeExprBuilder::MakeExpression("mask_last_n", {field0, field1}, res_mask_last_n);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {expr_mask_first_n, expr_mask_last_n},
                                TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 4;
  auto array0 = MakeArrowArrayUtf8({"aB-6", "ABcd-123456", "A#-c$%6", "A#-c$%6"},
                                   {true, true, true, true});
  auto array1 = MakeArrowArrayInt32({3, 6, 7, -2}, {true, true, true, true});
  // expected output
  auto exp_mask_first_n = MakeArrowArrayUtf8(
      {"xX-6", "XXxx-n23456", "X#-x$%n", "A#-c$%6"}, {true, true, true, true});
  auto exp_mask_last_n = MakeArrowArrayUtf8({"aX-n", "ABcd-nnnnnn", "X#-x$%n", "A#-c$%6"},
                                            {true, true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_mask_first_n, outputs.at(0));
  EXPECT_ARROW_ARRAY_EQUALS(exp_mask_last_n, outputs.at(1));
}

TEST_F(TestProjector, TestInstr) {
  // schema for input fields
  auto field0 = field("f0", arrow::utf8());
  auto field1 = field("f1", arrow::utf8());
  auto schema = arrow::schema({field0, field1});

  // output fields
  auto output_instr = field("instr", int32());

  // Build expression
  auto instr_expr =
      TreeExprBuilder::MakeExpression("instr", {field0, field1}, output_instr);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {instr_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 4;
  auto array0 =
      MakeArrowArrayUtf8({"hello world!", "apple, banana, mango", "", "open the door"},
                         {true, true, true, true});
  auto array1 =
      MakeArrowArrayUtf8({"world", "apple", "mango", ""}, {true, true, true, true});
  // expected output
  auto exp_sum = MakeArrowArrayInt32({7, 1, 0, 1}, {true, true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_sum, outputs.at(0));
}

TEST_F(TestProjector, TestNextDay) {
  // schema for input fields
  auto field0 = field("f0", arrow::date64());
  auto field1 = field("f1", arrow::utf8());
  auto schema = arrow::schema({field0, field1});

  // output fields
  auto field_next_day = field("nextday", arrow::date64());

  // Build expression
  auto next_day_exp =
      TreeExprBuilder::MakeExpression("next_day", {field0, field1}, field_next_day);

  // Build a projector for the expressions.
  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {next_day_exp}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 2;
  auto array0 = MakeArrowArrayDate64({1636366834000, 1636366834000}, {true, true});

  auto array1 = MakeArrowArrayUtf8({"FRIDAY", "FRI"}, {true, true});
  // expected output
  auto exp = MakeArrowArrayDate64({1636675200000, 1636675200000}, {true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp, outputs.at(0));
}

TEST_F(TestProjector, TestRegexpExtract) {
  // schema for input fields
  auto field0 = field("f0", arrow::utf8());
  auto field1 = field("f1", arrow::int32());
  auto schema = arrow::schema({field0, field1});

  // output fields
  auto field_extract = field("extract", arrow::utf8());

  // The pattern to match this sequence: string string - number
  std::string pattern(R"((\w+) (\w+) - (\d+))");
  auto literal = TreeExprBuilder::MakeStringLiteral(pattern);
  auto node0 = TreeExprBuilder::MakeField(field0);
  auto node1 = TreeExprBuilder::MakeField(field1);

  // Build expression
  auto regexp_extract_func = TreeExprBuilder::MakeFunction(
      "regexp_extract", {node0, literal, node1}, arrow::utf8());
  auto extract_expr = TreeExprBuilder::MakeExpression(regexp_extract_func, field_extract);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {extract_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 7;
  auto array0 = MakeArrowArrayUtf8(
      {"John Doe - 124", "John Doe - 124", "John Doe - 124", "John Doe - 124",
       "John Doe - 124 MoreString", "MoreString John Doe - 124", "stringthatdonotmatch"},
      {true, true, true, true, true, true, true});
  auto array1 = MakeArrowArrayInt32({1, 2, 3, 0, 0, 3, 0},
                                    {true, true, true, true, true, true, true});
  // expected output
  auto exp_extract = MakeArrowArrayUtf8(
      {"John", "Doe", "124", "John Doe - 124", "John Doe - 124", "124", ""},
      {true, true, true, true, true, true, true});

  // prepare input record batch
  auto in = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_extract, outputs.at(0));
}

TEST_F(TestProjector, TestRegexpExtractTwoArg) {
  // schema for input fields
  auto field0 = field("f0", arrow::utf8());
  auto schema = arrow::schema({field0});

  // output fields
  auto field_extract = field("extract", arrow::utf8());

  // The two-arg overload defaults to extracting the first capture group (index 1).
  std::string pattern(R"((\w+) (\w+))");
  auto literal = TreeExprBuilder::MakeStringLiteral(pattern);
  auto node0 = TreeExprBuilder::MakeField(field0);

  // Build expression with the two-arg overload: regexp_extract(string, pattern)
  auto regexp_extract_func =
      TreeExprBuilder::MakeFunction("regexp_extract", {node0, literal}, arrow::utf8());
  auto extract_expr = TreeExprBuilder::MakeExpression(regexp_extract_func, field_extract);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {extract_expr}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 3;
  auto array0 = MakeArrowArrayUtf8({"John Doe", "Ringo Beast", "stringthatdonotmatch"},
                                   {true, true, true});
  // expected output: first capture group, empty string when the pattern does not match
  auto exp_extract = MakeArrowArrayUtf8({"John", "Ringo", ""}, {true, true, true});

  // prepare input record batch
  auto in = arrow::RecordBatch::Make(schema, num_records, {array0});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_extract, outputs.at(0));
}

TEST_F(TestProjector, TestCastVarbinary) {
  auto field0 = field("f0", arrow::utf8());
  auto field1 = field("f1", arrow::int64());
  auto schema = arrow::schema({field0, field1});

  // output fields
  auto res_out1 = field("res_out1", arrow::binary());

  // Build expression
  auto cast_expr_1 =
      TreeExprBuilder::MakeExpression("castVARBINARY", {field0, field1}, res_out1);

  std::shared_ptr<Projector> projector;

  auto status = Projector::Make(schema, {cast_expr_1}, TestConfiguration(), &projector);

  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 2;

  auto array0 = MakeArrowArrayUtf8({"a", "abc"}, {true, true});

  auto array1 = MakeArrowArrayInt64({1, 3}, {true, true});

  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  auto out_1 = MakeArrowArrayBinary({"a", "abc"}, {true, true});

  arrow::ArrayVector outputs;

  // Evaluate expression
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  EXPECT_ARROW_ARRAY_EQUALS(out_1, outputs.at(0));
}

TEST_F(TestProjector, TestCastBinaryUTF) {
  auto field0 = field("f0", arrow::utf8());
  auto schema = arrow::schema({field0});

  // output fields
  auto res_out1 = field("res_out1", arrow::binary());

  // Build expression
  auto cast_expr_1 = TreeExprBuilder::MakeExpression("binary", {field0}, res_out1);

  std::shared_ptr<Projector> projector;

  auto status = Projector::Make(schema, {cast_expr_1}, TestConfiguration(), &projector);

  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 3;

  auto array0 = MakeArrowArrayUtf8({"a", "abc", ""}, {true, true, true});

  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  auto out_1 = MakeArrowArrayBinary({"a", "abc", ""}, {true, true, true});

  arrow::ArrayVector outputs;

  // Evaluate expression
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  EXPECT_ARROW_ARRAY_EQUALS(out_1, outputs.at(0));
}

TEST_F(TestProjector, TestCastBinaryBinary) {
  auto field0 = field("f0", arrow::binary());
  auto schema = arrow::schema({field0});

  // output fields
  auto res_out1 = field("res_out1", arrow::binary());

  // Build expression
  auto cast_expr_1 = TreeExprBuilder::MakeExpression("binary", {field0}, res_out1);

  std::shared_ptr<Projector> projector;

  auto status = Projector::Make(schema, {cast_expr_1}, TestConfiguration(), &projector);

  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 3;

  auto array0 =
      MakeArrowArrayUtf8({"\\x41\\x42\\x43", "\\x41\\x42", ""}, {true, true, true});

  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  auto out_1 =
      MakeArrowArrayBinary({"\\x41\\x42\\x43", "\\x41\\x42", ""}, {true, true, true});

  arrow::ArrayVector outputs;

  // Evaluate expression
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  EXPECT_ARROW_ARRAY_EQUALS(out_1, outputs.at(0));
}

TEST_F(TestProjector, TestUCase) {
  auto field0 = field("f0", arrow::utf8());
  auto schema = arrow::schema({field0});

  // output fields
  auto res_out1 = field("res_out1", arrow::utf8());

  // Build expression
  auto cast_expr_1 = TreeExprBuilder::MakeExpression("ucase", {field0}, res_out1);

  std::shared_ptr<Projector> projector;

  auto status = Projector::Make(schema, {cast_expr_1}, TestConfiguration(), &projector);

  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 3;

  auto array0 = MakeArrowArrayUtf8({"toupper", "AaAaAa", "路学sd学"}, {true, true, true});

  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  auto out_1 = MakeArrowArrayUtf8({"TOUPPER", "AAAAAA", "路学SD学"}, {true, true, true});

  arrow::ArrayVector outputs;

  // Evaluate expression
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  EXPECT_ARROW_ARRAY_EQUALS(out_1, outputs.at(0));
}

TEST_F(TestProjector, TestSubstringIndex) {
  auto field1 = field("f1", arrow::utf8());
  auto field2 = field("f2", arrow::utf8());
  auto field3 = field("f3", arrow::int32());
  auto schema = arrow::schema({field1, field2, field3});

  // output fields
  auto substring_index = field("substring", arrow::utf8());

  // Build expression
  auto substring_expr = TreeExprBuilder::MakeExpression(
      "substring_index", {field1, field2, field3}, substring_index);

  std::shared_ptr<Projector> projector;

  auto status =
      Projector::Make(schema, {substring_expr}, TestConfiguration(), &projector);

  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 3;

  auto array1 = MakeArrowArrayUtf8({"www||mysql||com", "www||mysql||com", "S;DCGS;JO!L"},
                                   {true, true, true});

  auto array2 = MakeArrowArrayUtf8({"||", "||", ";"}, {true, true, true});

  auto array3 = MakeArrowArrayInt32({2, -2, -1}, {true, true, true});

  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array1, array2, array3});

  auto out_1 =
      MakeArrowArrayUtf8({"www||mysql", "mysql||com", "JO!L"}, {true, true, true});

  arrow::ArrayVector outputs;

  // Evaluate expression
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  EXPECT_ARROW_ARRAY_EQUALS(out_1, outputs.at(0));
}

TEST_F(TestProjector, TestLCase) {
  auto field0 = field("f0", arrow::utf8());
  auto schema = arrow::schema({field0});

  // output fields
  auto res_out1 = field("res_out1", arrow::utf8());

  // Build expression
  auto cast_expr_1 = TreeExprBuilder::MakeExpression("lcase", {field0}, res_out1);

  std::shared_ptr<Projector> projector;

  auto status = Projector::Make(schema, {cast_expr_1}, TestConfiguration(), &projector);

  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 3;

  auto array0 = MakeArrowArrayUtf8({"TOLOWER", "AaAaAa", "路学SD学"}, {true, true, true});

  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  auto out_1 = MakeArrowArrayUtf8({"tolower", "aaaaaa", "路学sd学"}, {true, true, true});

  arrow::ArrayVector outputs;

  // Evaluate expression
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  EXPECT_ARROW_ARRAY_EQUALS(out_1, outputs.at(0));
}
TEST_F(TestProjector, TestTranslate) {
  // schema for input fields
  auto field0 = field("f0", arrow::utf8());
  auto field1 = field("f1", arrow::utf8());
  auto field2 = field("f2", arrow::utf8());

  auto schema_translate = arrow::schema({field0, field1, field2});

  // output fields
  auto field_translate = field("translate", arrow::utf8());

  // Build expression
  auto translate_expr = TreeExprBuilder::MakeExpression(
      "translate", {field0, field1, field2}, field_translate);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema_translate, {translate_expr}, TestConfiguration(),
                                &projector);

  EXPECT_TRUE(status.ok()) << status.message();

  // Create a row-batch with some sample data
  int num_records = 7;
  auto array0 = MakeArrowArrayUtf8({"a b c d", "abcde", "My Name Is JHONNY", "\n\n/n/n",
                                    "x大路学路x", "学大路学路大", "abcd"},
                                   {true, true, true, true, true, true, true});

  auto array1 = MakeArrowArrayUtf8({" ", "bd", "JHONNY", "/\n", "x", "学大", "abc"},
                                   {true, true, true, true, true, true, true});

  auto array2 = MakeArrowArrayUtf8({"", "xb", "XXXXX", "a~", "b", "12", "学大路"},
                                   {true, true, true, true, true, true, true});

  // expected output
  auto exp_translate = MakeArrowArrayUtf8({"abcd", "axcbe", "My Xame Is XXXXXX", "aa~n~n",
                                           "b大路学路b", "12路1路2", "学大路d"},
                                          {true, true, true, true, true, true, true});

  // prepare input record batch
  auto in_batch =
      arrow::RecordBatch::Make(schema_translate, num_records, {array0, array1, array2});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok()) << status.message();

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_translate, outputs.at(0));
}

TEST_F(TestProjector, TestMaskShowFirstLastN) {
  // schema for input fields
  auto f0 = field("f0", arrow::utf8());
  auto f1 = field("f1", int32());
  auto schema = arrow::schema({f0, f1});

  // output fields
  auto res_show_first_n = field("output", arrow::utf8());
  auto res_show_last_n = field("output", arrow::utf8());

  // Build expression
  auto expr_show_first_n =
      TreeExprBuilder::MakeExpression("mask_show_first_n", {f0, f1}, res_show_first_n);
  auto expr_show_last_n =
      TreeExprBuilder::MakeExpression("mask_show_last_n", {f0, f1}, res_show_last_n);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {expr_show_first_n, expr_show_last_n},
                                TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 4;
  auto array0 = MakeArrowArrayUtf8({"aB-6", "ABcd-123456", "A#-c$%6", "A#-c$%6"},
                                   {true, true, true, true});
  auto array1 = MakeArrowArrayInt32({3, 6, 0, -2}, {true, true, true, true});
  // expected output
  auto exp_show_first_n = MakeArrowArrayUtf8(
      {"aB-n", "ABcd-1nnnnn", "X#-x$%n", "X#-x$%n"}, {true, true, true, true});
  auto exp_show_last_n = MakeArrowArrayUtf8({"xB-6", "XXxx-123456", "X#-x$%n", "X#-x$%n"},
                                            {true, true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_show_first_n, outputs.at(0));
  EXPECT_ARROW_ARRAY_EQUALS(exp_show_last_n, outputs.at(1));
}

TEST_F(TestProjector, TestMaskAll) {
  // schema for input fields
  auto f0 = field("f0", arrow::utf8());
  auto f1 = field("f1", arrow::utf8());
  auto f2 = field("f2", arrow::utf8());
  auto f3 = field("f3", arrow::utf8());
  auto schema = arrow::schema({f0, f1, f2, f3});

  // output fields
  auto res_mask = field("output", arrow::utf8());

  // Build expression
  auto expr_mask = TreeExprBuilder::MakeExpression("mask", {f0, f1, f2, f3}, res_mask);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {expr_mask}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 3;
  auto array0 =
      MakeArrowArrayUtf8({"AßÇçd-123", "A的Ççd-123", "AßÇçd-123"}, {true, true, true});
  auto array1 = MakeArrowArrayUtf8({"X", "CAP", "Ç-"}, {true, true, true});
  auto array2 = MakeArrowArrayUtf8({"x", "low", "l-"}, {true, true, true});
  auto array3 = MakeArrowArrayUtf8({"n", "#", "[0-9]"}, {true, true, true});

  // expected output
  auto exp_mask = MakeArrowArrayUtf8(
      {"XxXxx-nnn", "CAPlowCAPlowlow-###", "Ç-l-Ç-l-l--[0-9][0-9][0-9]"},
      {true, true, true});

  // prepare input record batch
  auto in_batch =
      arrow::RecordBatch::Make(schema, num_records, {array0, array1, array2, array3});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_mask, outputs.at(0));
}

TEST_F(TestProjector, TestMaskUpperLower) {
  // schema for input fields
  auto f0 = field("f0", arrow::utf8());
  auto f1 = field("f1", arrow::utf8());
  auto f2 = field("f2", arrow::utf8());
  auto schema = arrow::schema({f0, f1, f2});

  // output fields
  auto res_mask = field("output", arrow::utf8());

  // Build expression
  auto expr_mask = TreeExprBuilder::MakeExpression("mask", {f0, f1, f2}, res_mask);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {expr_mask}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 3;
  auto array0 =
      MakeArrowArrayUtf8({"AßÇçd-123", "A的Ççd-123", "AßÇçd-123"}, {true, true, true});
  auto array1 = MakeArrowArrayUtf8({"X", "CAP", "Ç-"}, {true, true, true});
  auto array2 = MakeArrowArrayUtf8({"x", "low", "l-"}, {true, true, true});

  // expected output
  auto exp_mask = MakeArrowArrayUtf8(
      {"XxXxx-nnn", "CAPlowCAPlowlow-nnn", "Ç-l-Ç-l-l--nnn"}, {true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1, array2});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_mask, outputs.at(0));
}

TEST_F(TestProjector, TestMaskUpper) {
  // schema for input fields
  auto f0 = field("f0", arrow::utf8());
  auto f1 = field("f1", arrow::utf8());
  auto schema = arrow::schema({f0, f1});

  // output fields
  auto res_mask = field("output", arrow::utf8());

  // Build expression
  auto expr_mask = TreeExprBuilder::MakeExpression("mask", {f0, f1}, res_mask);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {expr_mask}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 3;
  auto array0 =
      MakeArrowArrayUtf8({"AßÇçd-123", "A的Ççd-123", "AßÇçd-123"}, {true, true, true});
  auto array1 = MakeArrowArrayUtf8({"X", "CAP", "Ç-"}, {true, true, true});

  // expected output
  auto exp_mask = MakeArrowArrayUtf8({"XxXxx-nnn", "CAPxCAPxx-nnn", "Ç-xÇ-xx-nnn"},
                                     {true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0, array1});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_mask, outputs.at(0));
}

TEST_F(TestProjector, TestMaskDefault) {
  // schema for input fields
  auto f0 = field("f0", arrow::utf8());
  auto schema = arrow::schema({f0});

  // output fields
  auto res_mask_default = field("output", arrow::utf8());

  // Build expression
  auto expr_mask = TreeExprBuilder::MakeExpression("mask", {f0}, res_mask_default);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {expr_mask}, TestConfiguration(), &projector);
  EXPECT_TRUE(status.ok());

  // Create a row-batch with some sample data
  int num_records = 3;
  auto array0 =
      MakeArrowArrayUtf8({"ABCcd-123", "A的Ççd-123", "abcd-Ⅷ"}, {true, true, true});

  // expected output
  auto exp_mask =
      MakeArrowArrayUtf8({"XXXxx-nnn", "XxXxx-nnn", "xxxx-n"}, {true, true, true});

  // prepare input record batch
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array0});

  // Evaluate expression
  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, pool_, &outputs);
  EXPECT_TRUE(status.ok());

  // Validate results
  EXPECT_ARROW_ARRAY_EQUALS(exp_mask, outputs.at(0));
}

TEST_F(TestProjector, TestSqrtInt32) {
  auto in_field = field("in", arrow::int32());
  auto schema = arrow::schema({in_field});
  auto out_field = field("out", arrow::float64());
  auto sqrt = TreeExprBuilder::MakeExpression("sqrt", {in_field}, out_field);

  std::shared_ptr<Projector> projector;
  ARROW_EXPECT_OK(Projector::Make(schema, {sqrt}, TestConfiguration(), &projector));

  int num_records = 4;
  auto array = MakeArrowArrayInt32({1, 4, 9, 16}, {true, true, true, true});
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array});
  auto out = MakeArrowArrayFloat64({1.0, 2.0, 3.0, 4.0}, {true, true, true, true});

  arrow::ArrayVector outs;
  ARROW_EXPECT_OK(projector->Evaluate(*in_batch, pool_, &outs));

  EXPECT_ARROW_ARRAY_EQUALS(out, outs.at(0));
}

TEST_F(TestProjector, TestSqrtInt64) {
  auto in_field = field("in", arrow::int64());
  auto schema = arrow::schema({in_field});
  auto out_field = field("out", arrow::float64());
  auto sqrt = TreeExprBuilder::MakeExpression("sqrt", {in_field}, out_field);

  std::shared_ptr<Projector> projector;
  ARROW_EXPECT_OK(Projector::Make(schema, {sqrt}, TestConfiguration(), &projector));

  int num_records = 4;
  auto array = MakeArrowArrayInt64({1, 9, 16, 25}, {true, true, true, true});
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array});
  auto out = MakeArrowArrayFloat64({1.0, 3.0, 4.0, 5.0}, {true, true, true, true});

  arrow::ArrayVector outs;
  ARROW_EXPECT_OK(projector->Evaluate(*in_batch, pool_, &outs));

  EXPECT_ARROW_ARRAY_EQUALS(out, outs.at(0));
}

TEST_F(TestProjector, TestSqrtFloat32) {
  auto in_field = field("in", arrow::float32());
  auto schema = arrow::schema({in_field});
  auto out_field = field("out", arrow::float64());
  auto sqrt = TreeExprBuilder::MakeExpression("sqrt", {in_field}, out_field);

  std::shared_ptr<Projector> projector;
  ARROW_EXPECT_OK(Projector::Make(schema, {sqrt}, TestConfiguration(), &projector));

  int num_records = 4;
  auto array =
      MakeArrowArrayFloat32({1.0f, 4.0f, 25.0f, 36.0f}, {true, true, true, true});
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array});
  auto out = MakeArrowArrayFloat64({1.0, 2.0, 5.0, 6.0}, {true, true, true, true});

  arrow::ArrayVector outs;
  ARROW_EXPECT_OK(projector->Evaluate(*in_batch, pool_, &outs));

  EXPECT_ARROW_ARRAY_EQUALS(out, outs.at(0));
}

TEST_F(TestProjector, TestSqrtFloat64) {
  auto in_field = field("in", arrow::float64());
  auto schema = arrow::schema({in_field});
  auto out_field = field("out", arrow::float64());
  auto sqrt = TreeExprBuilder::MakeExpression("sqrt", {in_field}, out_field);

  std::shared_ptr<Projector> projector;
  ARROW_EXPECT_OK(Projector::Make(schema, {sqrt}, TestConfiguration(), &projector));

  int num_records = 4;
  auto array = MakeArrowArrayFloat64({1.0, 4.0, 9.0, 16.0}, {true, true, true, true});
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array});
  auto out = MakeArrowArrayFloat64({1.0, 2.0, 3.0, 4.0}, {true, true, true, true});

  arrow::ArrayVector outs;
  ARROW_EXPECT_OK(projector->Evaluate(*in_batch, pool_, &outs));

  EXPECT_ARROW_ARRAY_EQUALS(out, outs.at(0));
}

TEST_F(TestProjector, TestExtendedFunctions) {
  auto in_field = field("in", arrow::int32());
  auto schema = arrow::schema({in_field});
  auto out_field = field("out", arrow::int64());
  // the multiply_by_two function is only available in the external function's IR bitcode
  auto multiply =
      TreeExprBuilder::MakeExpression("multiply_by_two", {in_field}, out_field);

  std::shared_ptr<Projector> projector;
  auto external_registry = std::make_shared<FunctionRegistry>();
  auto config_with_func_registry =
      TestConfigWithFunctionRegistry(std::move(external_registry));
  ARROW_EXPECT_OK(
      Projector::Make(schema, {multiply}, config_with_func_registry, &projector));

  int num_records = 4;
  auto array = MakeArrowArrayInt32({1, 2, 3, 4}, {true, true, true, true});
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array});
  auto out = MakeArrowArrayInt64({2, 4, 6, 8}, {true, true, true, true});

  arrow::ArrayVector outs;
  ARROW_EXPECT_OK(projector->Evaluate(*in_batch, pool_, &outs));
  EXPECT_ARROW_ARRAY_EQUALS(out, outs.at(0));
}

TEST_F(TestProjector, TestExtendedCFunctions) {
  auto in_field = field("in", arrow::int32());
  auto schema = arrow::schema({in_field});
  auto out_field = field("out", arrow::int64());
  auto multiply =
      TreeExprBuilder::MakeExpression("multiply_by_three", {in_field}, out_field);

  std::shared_ptr<Projector> projector;
  auto external_registry = std::make_shared<FunctionRegistry>();
  auto config_with_func_registry = TestConfigWithCFunction(std::move(external_registry));
  ARROW_EXPECT_OK(
      Projector::Make(schema, {multiply}, config_with_func_registry, &projector));

  int num_records = 4;
  auto array = MakeArrowArrayInt32({1, 2, 3, 4}, {true, true, true, true});
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array});
  auto out = MakeArrowArrayInt64({3, 6, 9, 12}, {true, true, true, true});

  arrow::ArrayVector outs;
  ARROW_EXPECT_OK(projector->Evaluate(*in_batch, pool_, &outs));
  EXPECT_ARROW_ARRAY_EQUALS(out, outs.at(0));
}

TEST_F(TestProjector, TestExtendedCFunctionsWithFunctionHolder) {
  auto multiple = TreeExprBuilder::MakeLiteral(5);
  auto in_field = field("in", arrow::int32());
  auto schema = arrow::schema({in_field});
  auto out_field = field("out", arrow::int64());

  auto in_node = TreeExprBuilder::MakeField(in_field);
  auto multiply_by_n_func =
      TreeExprBuilder::MakeFunction("multiply_by_n", {in_node, multiple}, arrow::int64());
  auto multiply = TreeExprBuilder::MakeExpression(multiply_by_n_func, out_field);

  std::shared_ptr<Projector> projector;
  auto external_registry = std::make_shared<FunctionRegistry>();
  auto config_with_func_registry =
      TestConfigWithHolderFunction(std::move(external_registry));
  ARROW_EXPECT_OK(
      Projector::Make(schema, {multiply}, config_with_func_registry, &projector));

  int num_records = 4;
  auto array = MakeArrowArrayInt32({1, 2, 3, 4}, {true, true, true, true});
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array});
  auto out = MakeArrowArrayInt64({5, 10, 15, 20}, {true, true, true, true});

  arrow::ArrayVector outs;
  ARROW_EXPECT_OK(projector->Evaluate(*in_batch, pool_, &outs));
  EXPECT_ARROW_ARRAY_EQUALS(out, outs.at(0));
}

TEST_F(TestProjector, TestExtendedCFunctionThatNeedsContext) {
  auto in_field = field("in", arrow::utf8());
  auto schema = arrow::schema({in_field});
  auto out_field = field("out", arrow::utf8());
  auto multiply =
      TreeExprBuilder::MakeExpression("multiply_by_two_formula", {in_field}, out_field);

  std::shared_ptr<Projector> projector;
  auto external_registry = std::make_shared<FunctionRegistry>();
  auto config_with_func_registry =
      TestConfigWithContextFunction(std::move(external_registry));
  ARROW_EXPECT_OK(
      Projector::Make(schema, {multiply}, config_with_func_registry, &projector));

  int num_records = 4;
  auto array = MakeArrowArrayUtf8({"1", "2", "3", "10"}, {true, true, true, true});
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {array});
  auto out = MakeArrowArrayUtf8({"1x2", "2x2", "3x2", "10x2"}, {true, true, true, true});

  arrow::ArrayVector outs;
  ARROW_EXPECT_OK(projector->Evaluate(*in_batch, pool_, &outs));
  EXPECT_ARROW_ARRAY_EQUALS(out, outs.at(0));
}

// scratch_length takes arena scratch memory but returns an int32. The arena must still be
// released after each row.
TEST_F(TestProjector, TestExtendedCFunctionArenaGrowth) {
  constexpr int kNumRecords = 1 << 18;
  constexpr int kStringLen = 64;
  // 16 MiB of scratch for the whole batch if it is not released row by row.
  constexpr int64_t kScratchBytes = static_cast<int64_t>(kNumRecords) * kStringLen;
  // Outputs and one arena chunk need about 1 MiB when it is released.
  constexpr int64_t kMaxBatchBytes = kScratchBytes / 4;

  auto in_field = field("in", arrow::utf8());
  auto schema = arrow::schema({in_field});
  auto out_field = field("out", arrow::int32());
  auto expr = TreeExprBuilder::MakeExpression("scratch_length", {in_field}, out_field);

  std::shared_ptr<Projector> projector;
  auto external_registry = std::make_shared<FunctionRegistry>();
  auto config = TestConfigWithArenaScratchFunction(std::move(external_registry));
  ASSERT_OK(Projector::Make(schema, {expr}, config, &projector));

  std::vector<std::string> values(kNumRecords, std::string(kStringLen, 'a'));
  std::vector<bool> validity(kNumRecords, true);
  auto in_batch = arrow::RecordBatch::Make(schema, kNumRecords,
                                           {MakeArrowArrayUtf8(values, validity)});
  auto expected =
      MakeArrowArrayInt32(std::vector<int32_t>(kNumRecords, kStringLen), validity);

  auto* default_pool = arrow::default_memory_pool();
  const int64_t before = default_pool->total_bytes_allocated();
  arrow::ArrayVector outputs;
  ASSERT_OK(projector->Evaluate(*in_batch, pool_, &outputs));
  const int64_t allocated = default_pool->total_bytes_allocated() - before;

  EXPECT_ARROW_ARRAY_EQUALS(expected, outputs.at(0));
  EXPECT_LT(allocated, kMaxBatchBytes)
      << "allocated " << allocated / (1 << 20) << " MiB while evaluating " << kNumRecords
      << " rows; the arena is not released per row";
}

TEST_F(TestProjector, TestRandomNoArgs) {
  // Test random() with no arguments - returns double in [0, 1)
  auto dummy_field = field("dummy", arrow::int32());
  auto schema = arrow::schema({dummy_field});
  auto out_field = field("out", arrow::float64());

  auto rand_node = TreeExprBuilder::MakeFunction("random", {}, arrow::float64());
  auto expr = TreeExprBuilder::MakeExpression(rand_node, out_field);

  std::shared_ptr<Projector> projector;
  ARROW_EXPECT_OK(Projector::Make(schema, {expr}, TestConfiguration(), &projector));

  int num_records = 100;
  auto dummy_array = MakeArrowArrayInt32(std::vector<int32_t>(num_records, 0),
                                         std::vector<bool>(num_records, true));
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {dummy_array});

  arrow::ArrayVector outs;
  ARROW_EXPECT_OK(projector->Evaluate(*in_batch, pool_, &outs));

  // Verify all values are in range [0, 1)
  auto result = std::dynamic_pointer_cast<arrow::DoubleArray>(outs.at(0));
  EXPECT_EQ(result->length(), num_records);
  EXPECT_EQ(result->null_count(), 0);
  for (int i = 0; i < num_records; i++) {
    double value = result->Value(i);
    EXPECT_GE(value, 0.0);
    EXPECT_LT(value, 1.0);
  }
}

TEST_F(TestProjector, TestRandomWithSeed) {
  // Test rand(seed) - with seed literal, returns double in [0, 1)
  auto dummy_field = field("dummy", arrow::int32());
  auto schema = arrow::schema({dummy_field});
  auto out_field = field("out", arrow::float64());

  auto seed_literal = TreeExprBuilder::MakeLiteral(static_cast<int32_t>(12345));
  auto rand_node =
      TreeExprBuilder::MakeFunction("rand", {seed_literal}, arrow::float64());
  auto expr = TreeExprBuilder::MakeExpression(rand_node, out_field);

  std::shared_ptr<Projector> projector;
  ARROW_EXPECT_OK(Projector::Make(schema, {expr}, TestConfiguration(), &projector));

  int num_records = 100;
  auto dummy_array = MakeArrowArrayInt32(std::vector<int32_t>(num_records, 0),
                                         std::vector<bool>(num_records, true));
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {dummy_array});

  arrow::ArrayVector outs;
  ARROW_EXPECT_OK(projector->Evaluate(*in_batch, pool_, &outs));

  // Verify all values are in range [0, 1)
  auto result = std::dynamic_pointer_cast<arrow::DoubleArray>(outs.at(0));
  EXPECT_EQ(result->length(), num_records);
  EXPECT_EQ(result->null_count(), 0);
  for (int i = 0; i < num_records; i++) {
    double value = result->Value(i);
    EXPECT_GE(value, 0.0);
    EXPECT_LT(value, 1.0);
  }
}

TEST_F(TestProjector, TestRandIntegerNoArgs) {
  // Test rand_integer() with no arguments - full int32 range
  auto dummy_field = field("dummy", arrow::int32());
  auto schema = arrow::schema({dummy_field});
  auto out_field = field("out", arrow::int32());

  auto rand_int_node = TreeExprBuilder::MakeFunction("rand_integer", {}, arrow::int32());
  auto expr = TreeExprBuilder::MakeExpression(rand_int_node, out_field);

  std::shared_ptr<Projector> projector;
  ARROW_EXPECT_OK(Projector::Make(schema, {expr}, TestConfiguration(), &projector));

  int num_records = 100;
  auto dummy_array = MakeArrowArrayInt32(std::vector<int32_t>(num_records, 0),
                                         std::vector<bool>(num_records, true));
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {dummy_array});

  arrow::ArrayVector outs;
  ARROW_EXPECT_OK(projector->Evaluate(*in_batch, pool_, &outs));

  // Verify all values are valid int32 (no specific range check for full range)
  auto result = std::dynamic_pointer_cast<arrow::Int32Array>(outs.at(0));
  EXPECT_EQ(result->length(), num_records);
  EXPECT_EQ(result->null_count(), 0);
}

TEST_F(TestProjector, TestRandIntegerWithRange) {
  // Test rand_integer(10) - range [0, 9]
  auto dummy_field = field("dummy", arrow::int32());
  auto schema = arrow::schema({dummy_field});
  auto out_field = field("out", arrow::int32());

  auto range_literal = TreeExprBuilder::MakeLiteral(static_cast<int32_t>(10));
  auto rand_int_node =
      TreeExprBuilder::MakeFunction("rand_integer", {range_literal}, arrow::int32());
  auto expr = TreeExprBuilder::MakeExpression(rand_int_node, out_field);

  std::shared_ptr<Projector> projector;
  ARROW_EXPECT_OK(Projector::Make(schema, {expr}, TestConfiguration(), &projector));

  int num_records = 100;
  auto dummy_array = MakeArrowArrayInt32(std::vector<int32_t>(num_records, 0),
                                         std::vector<bool>(num_records, true));
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {dummy_array});

  arrow::ArrayVector outs;
  ARROW_EXPECT_OK(projector->Evaluate(*in_batch, pool_, &outs));

  // Verify all values are in range [0, 9]
  auto result = std::dynamic_pointer_cast<arrow::Int32Array>(outs.at(0));
  EXPECT_EQ(result->length(), num_records);
  EXPECT_EQ(result->null_count(), 0);
  for (int i = 0; i < num_records; i++) {
    int32_t value = result->Value(i);
    EXPECT_GE(value, 0);
    EXPECT_LT(value, 10);
  }
}

TEST_F(TestProjector, TestRandIntegerWithMinMax) {
  // Test rand_integer(5, 15) - range [5, 15] inclusive
  auto dummy_field = field("dummy", arrow::int32());
  auto schema = arrow::schema({dummy_field});
  auto out_field = field("out", arrow::int32());

  auto min_literal = TreeExprBuilder::MakeLiteral(static_cast<int32_t>(5));
  auto max_literal = TreeExprBuilder::MakeLiteral(static_cast<int32_t>(15));
  auto rand_int_node = TreeExprBuilder::MakeFunction(
      "rand_integer", {min_literal, max_literal}, arrow::int32());
  auto expr = TreeExprBuilder::MakeExpression(rand_int_node, out_field);

  std::shared_ptr<Projector> projector;
  ARROW_EXPECT_OK(Projector::Make(schema, {expr}, TestConfiguration(), &projector));

  int num_records = 100;
  auto dummy_array = MakeArrowArrayInt32(std::vector<int32_t>(num_records, 0),
                                         std::vector<bool>(num_records, true));
  auto in_batch = arrow::RecordBatch::Make(schema, num_records, {dummy_array});

  arrow::ArrayVector outs;
  ARROW_EXPECT_OK(projector->Evaluate(*in_batch, pool_, &outs));

  // Verify all values are in range [5, 15] inclusive
  auto result = std::dynamic_pointer_cast<arrow::Int32Array>(outs.at(0));
  EXPECT_EQ(result->length(), num_records);
  EXPECT_EQ(result->null_count(), 0);
  for (int i = 0; i < num_records; i++) {
    int32_t value = result->Value(i);
    EXPECT_GE(value, 5);
    EXPECT_LE(value, 15);
  }
}

// Two schemas that differ only in the nullability of a field must not share a cached
// projector, and a batch must match the schema the projector was built with. This
// records the current behavior end to end, through the shared compiled-expression cache.
TEST_F(TestProjector, TestProjectCacheSchemasDifferingInNullability) {
  auto nullable_field = field("cache_nullability_f0", int32(), true);
  auto required_field = field("cache_nullability_f0", int32(), false);
  auto nullable_schema = arrow::schema({nullable_field});
  auto required_schema = arrow::schema({required_field});
  ASSERT_FALSE(nullable_schema->Equals(*required_schema));

  // The same expression on each schema's own field: f0 + 10.
  auto make_expression = [](const FieldPtr& input) {
    auto node = TreeExprBuilder::MakeFunction(
        "add", {TreeExprBuilder::MakeField(input), TreeExprBuilder::MakeLiteral(10)},
        int32());
    return TreeExprBuilder::MakeExpression(node, field("res", int32()));
  };
  auto configuration = TestConfiguration();

  std::shared_ptr<Projector> nullable_projector;
  ASSERT_OK(Projector::Make(nullable_schema, {make_expression(nullable_field)},
                            configuration, &nullable_projector));
  EXPECT_FALSE(nullable_projector->GetBuiltFromCache());

  // The other schema is a different cache entry, not a hit on the first one.
  std::shared_ptr<Projector> required_projector;
  ASSERT_OK(Projector::Make(required_schema, {make_expression(required_field)},
                            configuration, &required_projector));
  EXPECT_FALSE(required_projector->GetBuiltFromCache());

  // Building each one again is a hit on its own entry.
  std::shared_ptr<Projector> nullable_again;
  ASSERT_OK(Projector::Make(nullable_schema, {make_expression(nullable_field)},
                            configuration, &nullable_again));
  EXPECT_TRUE(nullable_again->GetBuiltFromCache());
  std::shared_ptr<Projector> required_again;
  ASSERT_OK(Projector::Make(required_schema, {make_expression(required_field)},
                            configuration, &required_again));
  EXPECT_TRUE(required_again->GetBuiltFromCache());

  // Each projector evaluates correctly on a batch of its own schema, including a null.
  auto nullable_batch = arrow::RecordBatch::Make(
      nullable_schema, 3, {MakeArrowArrayInt32({1, 2, 3}, {true, false, true})});
  auto required_batch =
      arrow::RecordBatch::Make(required_schema, 3, {MakeArrowArrayInt32({1, 2, 3})});
  auto expected_nullable = MakeArrowArrayInt32({11, 0, 13}, {true, false, true});
  auto expected_required = MakeArrowArrayInt32({11, 12, 13});

  for (const auto& projector : {nullable_projector, nullable_again}) {
    arrow::ArrayVector outputs;
    ASSERT_OK(projector->Evaluate(*nullable_batch, pool_, &outputs));
    EXPECT_ARROW_ARRAY_EQUALS(expected_nullable, outputs.at(0));
  }
  for (const auto& projector : {required_projector, required_again}) {
    arrow::ArrayVector outputs;
    ASSERT_OK(projector->Evaluate(*required_batch, pool_, &outputs));
    EXPECT_ARROW_ARRAY_EQUALS(expected_required, outputs.at(0));
  }

  // A batch of the other schema is rejected, in both directions.
  arrow::ArrayVector outputs;
  auto status = nullable_projector->Evaluate(*required_batch, pool_, &outputs);
  EXPECT_TRUE(status.IsInvalid()) << status.ToString();
  status = required_projector->Evaluate(*nullable_batch, pool_, &outputs);
  EXPECT_TRUE(status.IsInvalid()) << status.ToString();
}

namespace {

// Compiles round(float64, int32) through the Gandiva JIT and evaluates it on the
// inputs. Unlike the native tests in extended_math_ops_test.cc, this compiles the whole
// round_float64_int32, including the powl(10, scale) fallback in get_scale_multiplier,
// which LLVM lowers to exp10. That is what the Darwin triple fix in engine.cc covers.
// The decimal128 round tests in decimal_test.cc use integer arithmetic instead and
// never reach exp10.
void EvaluateRoundFloat64(const std::vector<double>& values,
                          const std::vector<int32_t>& scales, bool optimize,
                          std::shared_ptr<arrow::Array>* result) {
  auto field_value = arrow::field("value", arrow::float64());
  auto field_scale = arrow::field("scale", arrow::int32());
  auto schema = arrow::schema({field_value, field_scale});
  auto field_result = arrow::field("result", arrow::float64());

  auto round_fn = TreeExprBuilder::MakeFunction(
      "round",
      {TreeExprBuilder::MakeField(field_value), TreeExprBuilder::MakeField(field_scale)},
      arrow::float64());
  auto expr = TreeExprBuilder::MakeExpression(round_fn, field_result);
  auto configuration = ConfigurationBuilder().build(optimize);

  std::shared_ptr<Projector> projector;
  auto status = Projector::Make(schema, {expr}, configuration, &projector);
  ASSERT_TRUE(status.ok()) << status.message();

  std::vector<bool> valid(values.size(), true);
  auto in_batch = arrow::RecordBatch::Make(
      schema, static_cast<int>(values.size()),
      {MakeArrowArrayFloat64(values, valid), MakeArrowArrayInt32(scales, valid)});

  arrow::ArrayVector outputs;
  status = projector->Evaluate(*in_batch, arrow::default_memory_pool(), &outputs);
  ASSERT_TRUE(status.ok()) << status.message();
  ASSERT_EQ(outputs.size(), 1u);
  *result = outputs.at(0);
}

// Runs the case with IR optimization off and on, and checks the result each time.
// Without the Darwin triple fix, compiling round(float64, int32) aborts the process
// on macOS ("no libcall available for fexp10"), whatever the scale values are.
void CheckRoundFloat64(const std::vector<double>& values,
                       const std::vector<int32_t>& scales,
                       const std::vector<double>& expected_values) {
  auto expected = MakeArrowArrayFloat64(expected_values,
                                        std::vector<bool>(expected_values.size(), true));
  for (bool optimize : {false, true}) {
    SCOPED_TRACE(optimize ? "optimize=true" : "optimize=false");
    std::shared_ptr<arrow::Array> result;
    ASSERT_NO_FATAL_FAILURE(EvaluateRoundFloat64(values, scales, optimize, &result));
    EXPECT_ARROW_ARRAY_EQUALS(expected, result);
  }
}

}  // namespace

TEST_F(TestProjector, TestRoundFloat64ScaleInLookupTable) {
  // Scales served by the lookup table
  CheckRoundFloat64({1.26, 2.34}, {1, 1}, {1.3, 2.3});
}

TEST_F(TestProjector, TestRoundFloat64ScaleAtTableBoundary) {
  // The first scale outside the lookup table (20); values come back unchanged
  CheckRoundFloat64({1.26, -1.26}, {20, 20}, {1.26, -1.26});
}

TEST_F(TestProjector, TestRoundFloat64LargeScale) {
  // Scales well above the table need no rounding
  CheckRoundFloat64({1.26, 2.34, -1.26}, {25, 30, 25}, {1.26, 2.34, -1.26});
}

TEST_F(TestProjector, TestRoundFloat64NegativeScale) {
  // Negative scales are also outside the table; these inputs round to 0
  CheckRoundFloat64({1.26, 2.34}, {-2, -1}, {0.0, 0.0});
}

TEST_F(TestProjector, TestRoundFloat64MixedScalesInOneBatch) {
  // Table path (1), exp10 path (25, -1) and the table's last entry (19) in one batch
  CheckRoundFloat64({1.26, 1.26, 2.5, 1.26}, {1, 25, -1, 19}, {1.3, 1.26, 0.0, 1.26});
}

TEST_F(TestProjector, TestRoundFloat64LargeValuesSkipRounding) {
  // |x| >= 2^52 / 10^scale is returned unchanged
  CheckRoundFloat64({1e300, -1e300, 4.5e15}, {1, 1, 1}, {1e300, -1e300, 4.5e15});
}

TEST_F(TestProjector, TestRoundFloat64ZeroValue) {
  CheckRoundFloat64({0.0, 0.0, 0.0}, {0, 25, -3}, {0.0, 0.0, 0.0});
}

}  // namespace gandiva
