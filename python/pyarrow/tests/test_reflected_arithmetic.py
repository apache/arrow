# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import operator

import pyarrow as pa
import pytest


@pytest.mark.parametrize("factory", [pa.scalar, lambda x: pa.array([x, None])])
@pytest.mark.parametrize(("operation", "expected"), [
    (operator.add, 9), (operator.sub, 3), (operator.mul, 18),
    (operator.truediv, 2), (operator.pow, 216), (operator.and_, 2),
    (operator.or_, 7), (operator.xor, 5), (operator.lshift, 48),
    (operator.rshift, 0),
])
def test_reflected_arithmetic(factory, operation, expected):
    operand = factory(3)
    result = operation(6, operand)
    if isinstance(operand, pa.Array):
        assert result.equals(pa.array([expected, None]))
    else:
        assert result.equals(pa.scalar(expected))


@pytest.mark.parametrize("operand", [pa.scalar(3), pa.array([3])])
def test_unsupported_reflected_arithmetic(operand):
    with pytest.raises(TypeError, match="unsupported operand"):
        operator.add(object(), operand)
