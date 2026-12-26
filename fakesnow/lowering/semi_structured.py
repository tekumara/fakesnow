"""AST lowering for Snowflake semi-structured expressions with cross-pass or DuckDB target-IR interactions."""

from __future__ import annotations

import re

from sqlglot import Expr, exp
from sqlglot.dialects.dialect import array_sort_order

_SIMPLE_JSON_KEY = re.compile(r"^[A-Za-z0-9_]+$")

# Snowflake string-like types that warrant JSONExtractScalar (->>) for unquoted strings.
_STRING_CAST_TYPES = frozenset(
    {
        exp.DataType.Type.VARCHAR,
        exp.DataType.Type.TEXT,
        exp.DataType.Type.NVARCHAR,
    }
)

# Array expressions that return a DuckDB LIST, mapped to arg keys expecting a DuckDB LIST.
LIST_RETURNING_ARGS: dict[type[Expr], tuple[str, ...]] = {
    exp.ArrayAppend: ("this",),
    exp.ArrayCompact: ("this",),
    exp.ArrayConcat: ("this", "expressions"),
    exp.ArrayConstructCompact: (),
    exp.ArrayDistinct: ("this",),
    exp.ArrayExcept: ("this", "expression"),
    exp.ArrayFilter: ("this",),
    exp.ArrayInsert: ("this",),
    exp.ArrayIntersect: ("expressions",),
    exp.ArrayPrepend: ("this",),
    exp.ArrayRemove: ("this",),
    exp.ArrayRemoveAt: ("this",),
    exp.ArrayReverse: ("this",),
    exp.ArraySlice: ("this",),
    exp.ArraySort: ("this",),
    exp.ArraysZip: ("expressions",),
    exp.StrtokToArray: (),
    exp.ToArray: ("this",),
}

# All expressions that consume a DuckDB LIST, mapped to arg keys expecting a DuckDB LIST.
_LIST_ARG_KEYS: dict[type[Expr], tuple[str, ...]] = {
    **LIST_RETURNING_ARGS,
    exp.ArrayAll: ("this",),
    exp.ArrayAny: ("this",),
    exp.ArrayContainedBy: ("this", "expression"),
    exp.ArrayContains: ("this",),
    exp.ArrayContainsAll: ("this", "expression"),
    exp.ArrayFirst: ("this",),
    exp.ArrayLast: ("this",),
    exp.ArrayMax: ("this",),
    exp.ArrayMin: ("this",),
    exp.ArrayOverlaps: ("this", "expression"),
    exp.ArrayPosition: ("this",),
    exp.ArraySum: ("this",),
    exp.ArrayToString: ("this",),
}


def _is_list_arg(expression: Expr) -> bool:
    """Return True when expression is in a DuckDB LIST argument position."""
    node = expression
    while isinstance(node.parent, exp.Paren):
        node = node.parent

    parent = node.parent
    if parent is None:
        return False

    return node.arg_key in _LIST_ARG_KEYS.get(type(parent), ())


def _returns_json(expression: Expr) -> bool:
    """Identify operands whose SQL carries a JSON array."""
    if isinstance(expression, (exp.Split, exp.ParseJSON, exp.Flatten, exp.JSONFormat)):
        return True
    if isinstance(expression, exp.Cast):
        return expression.to.this in (exp.DType.JSON, exp.DType.VARIANT, exp.DType.ARRAY)
    if isinstance(expression, exp.Anonymous):
        return expression.name.upper() in ("JSON_ARRAY", "TO_JSON")
    # The generator serializes ARRAY_AGG after its ordering or window clause.
    if isinstance(expression, exp.Window):
        expression = expression.this
    if isinstance(expression, exp.WithinGroup):
        expression = expression.this
    return isinstance(expression, exp.ArrayAgg)


def array_construct_etc(expression: Expr) -> Expr:
    """Convert DuckDB LIST-producing array expressions to JSON outside LIST argument positions."""
    if not (
        isinstance(expression, exp.Array)
        or type(expression) in LIST_RETURNING_ARGS
        or (
            isinstance(expression, exp.GenerateSeries)
            and not isinstance(expression.parent, (exp.From, exp.Join, exp.Table, exp.TableFromRows, exp.Unnest))
        )
    ) or _is_list_arg(expression):
        return expression

    if isinstance(expression, exp.Array):
        return exp.Anonymous(this="json_array", expressions=expression.expressions)
    return exp.Cast(this=expression, to=exp.DataType(this=exp.DataType.Type.JSON, nested=False))


def _with_list(values: Expr, name: exp.Identifier, body: Expr) -> Expr:
    """Bind a list once while using it in a list expression."""
    return exp.func(
        "list_extract",
        exp.func("list_transform", exp.Array(expressions=[values]), exp.Lambda(this=body, expressions=[name])),
        1,
    )


def _json_list_keys(items: exp.Identifier) -> Expr:
    value = exp.to_identifier("value")
    variant = exp.DataType(this=exp.DType.USERDEFINED, kind="VARIANT")
    numeric = exp.In(
        this=exp.func("json_type", value.copy()),
        expressions=[exp.Literal.string(kind) for kind in ("BIGINT", "UBIGINT", "DOUBLE")],
    )
    # Use one numeric type for comparisons and keep VARIANT's comparison for other JSON types.
    key = exp.If(
        this=numeric,
        true=exp.cast(exp.cast(value, "DOUBLE"), variant),
        false=exp.cast(value, variant),
    )
    return exp.func("list_transform", items.copy(), exp.Lambda(this=key, expressions=[value]))


def _first_occurrences(items: exp.Identifier, keys: exp.Identifier) -> Expr:
    value, index = map(exp.to_identifier, ("value", "idx"))
    key = exp.func("list_extract", keys.copy(), index.copy())
    first = exp.EQ(this=exp.func("list_position", keys.copy(), key), expression=index.copy())
    return exp.func("list_filter", items.copy(), exp.Lambda(this=first, expressions=[value, index]))


def array_list_operation(expression: Expr) -> Expr:
    """Accept arrays stored as JSON as well as native LISTs."""
    operand = expression.this
    if not _returns_json(operand.unnest()):
        return array_construct_etc(expression)

    if isinstance(expression, exp.ArrayToString):
        # Casting from scalar JSON decodes JSON strings for ARRAY_TO_STRING.
        json_array = exp.cast(operand, "JSON")
        expression.set("this", exp.cast(json_array, exp.DataType(this=exp.DType.USERDEFINED, kind="VARCHAR[]")))
        return expression

    items = exp.to_identifier("items")
    values = exp.cast(exp.cast(operand, "JSON"), exp.DataType(this=exp.DType.USERDEFINED, kind="JSON[]"))
    if isinstance(expression, exp.ArrayDistinct):
        keys = exp.to_identifier("keys")
        result = _with_list(_json_list_keys(items), keys, _first_occurrences(items, keys))
    elif isinstance(expression, exp.ArraySort):
        ascending, nulls_first = array_sort_order(expression) or (True, False)
        positions = exp.func(
            "list_grade_up",
            _json_list_keys(items),
            exp.Literal.string("ASC" if ascending else "DESC"),
            exp.Literal.string("NULLS FIRST" if nulls_first else "NULLS LAST"),
        )
        result = exp.func("list_select", items.copy(), positions)
    else:
        return expression

    result = _with_list(values, items, result)
    # Keep JSON-backed results in the same representation as other JSON arrays.
    return exp.func("to_json", result)


def flatten_value_cast_as_varchar(expression: Expr) -> Expr:
    """Return raw unquoted string when FLATTEN VALUE is cast to VARCHAR/TEXT."""
    if (
        isinstance(expression, exp.Cast)
        and isinstance(expression.this, exp.Column)
        and expression.this.name.upper() == "VALUE"
        and expression.to.this in (exp.DataType.Type.VARCHAR, exp.DataType.Type.TEXT)
        and (select := expression.find_ancestor(exp.Select))
        and select.find(exp.Explode)
    ):
        return exp.JSONExtractScalar(this=expression.this, expression=exp.JSONPath(expressions=[exp.JSONPathRoot()]))
    return expression


def indices_to_json_extract(expression: Expr) -> Expr:
    """Convert bracket indexing on objects and arrays to json_extract or json_extract_string."""
    if (
        isinstance(expression, exp.Bracket)
        and len(expression.expressions) == 1
        and (index := expression.expressions[0])
        and isinstance(index, exp.Literal)
        and index.this
    ):
        klass = (
            exp.JSONExtractScalar
            if isinstance(expression.parent, exp.Cast) and expression.parent.to.this in _STRING_CAST_TYPES
            else exp.JSONExtract
        )
        if index.is_string:
            key = index.this
            path = f"$.{key}" if _SIMPLE_JSON_KEY.match(key) else key
            return klass(this=expression.this, expression=exp.Literal(this=path, is_string=True))
        return klass(this=expression.this, expression=exp.Literal(this=f"$[{index.this}]", is_string=True))
    return expression


def json_extract_cast_as_varchar(expression: Expr) -> Expr:
    """Use DuckDB ->> when casting JSON extraction to another type."""
    if (
        isinstance(expression, exp.Cast)
        and (je := expression.this)
        and isinstance(je, exp.JSONExtract)
        and (path := je.expression)
        and isinstance(path, exp.JSONPath)
    ):
        je.replace(exp.JSONExtractScalar(this=je.this, expression=path))
    return expression


def json_extract_cased_as_varchar(expression: Expr) -> Expr:
    """Use DuckDB ->> inside UPPER/LOWER on a JSONExtract."""
    if (
        isinstance(expression, (exp.Upper, exp.Lower))
        and (gp := expression.this)
        and isinstance(gp, exp.JSONExtract)
        and (path := gp.expression)
        and isinstance(path, exp.JSONPath)
    ):
        expression.set("this", exp.JSONExtractScalar(this=gp.this, expression=path))
    return expression


def trim_cast_varchar(expression: Expr) -> Expr:
    """Snowflake's TRIM casts input to VARCHAR implicitly."""
    if not isinstance(expression, exp.Trim):
        return expression
    operand = expression.this
    if isinstance(operand, exp.Cast) and operand.to.this in (exp.DataType.Type.VARCHAR, exp.DataType.Type.TEXT):
        return expression
    # replace only the operand, the node also holds the side (LTRIM, RTRIM) and the characters to trim
    expression.set(
        "this", exp.Cast(this=operand, to=exp.DataType(this=exp.DataType.Type.VARCHAR, nested=False, prefix=False))
    )
    return expression
