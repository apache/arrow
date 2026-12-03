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
