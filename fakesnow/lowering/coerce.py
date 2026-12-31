"""Implicit type coercions that Snowflake applies and DuckDB rejects."""

from __future__ import annotations

from sqlglot import Expr, exp


def varchar_operands_to_number(expression: Expr) -> Expr:
    """Cast VARCHAR operands to FLOAT when another operand is a FLOAT, or to NUMBER(18, 5) when it's another number.

    Only operands that are explicitly cast to VARCHAR are recognised, because column types aren't known here.
    """
    operands = [operand for operand in expression.iter_expressions() if isinstance(operand, exp.Condition)]
    if any(_is_cast_to(operand, exp.DataType.FLOAT_TYPES) for operand in operands):
        number_type = "DOUBLE"
    elif any(operand.is_number or _is_cast_to(operand, exp.DataType.NUMERIC_TYPES) for operand in operands):
        number_type = "DECIMAL(18, 5)"
    else:
        return expression

    for operand in operands:
        if _is_cast_to(operand, exp.DataType.TEXT_TYPES):
            operand.replace(exp.cast(operand.copy(), number_type))
    return expression


def _is_cast_to(expression: Expr, types: set[exp.DType]) -> bool:
    expression = expression.unnest()
    return isinstance(expression, (exp.Cast, exp.TryCast)) and expression.to.is_type(*types)
