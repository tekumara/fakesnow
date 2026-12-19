"""Lowering for Snowflake semi-structured types (JSON, VARIANT, ARRAY, OBJECT, FLATTEN)."""

from __future__ import annotations

import re

from sqlglot import Expr, exp

_FS_OBJECT_CONSTRUCT = "_FS_GLOBAL.MAIN._FS_OBJECT_CONSTRUCT"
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

_STAR_FILTERS = ("ilike", "except_", "replace", "rename")


def _is_list_arg(expression: Expr) -> bool:
    """Return True when expression is in a DuckDB LIST argument position."""
    node = expression
    while isinstance(node.parent, exp.Paren):
        node = node.parent

    parent = node.parent
    if parent is None:
        return False

    if isinstance(parent, exp.Anonymous) and parent.name.upper() == _FS_OBJECT_CONSTRUCT:
        return True

    return node.arg_key in _LIST_ARG_KEYS.get(type(parent), ())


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


def array_size(expression: Expr) -> Expr:
    if isinstance(expression, exp.ArraySize):
        jal = exp.Anonymous(this="json_array_length", expressions=[expression.this])
        is_json_array = exp.EQ(
            this=exp.Anonymous(this="json_type", expressions=[expression.this.copy()]),
            expression=exp.Literal(this="ARRAY", is_string=True),
        )
        return exp.Case(ifs=[exp.If(this=is_json_array, true=jal)])
    return expression


def array_flatten(expression: Expr) -> Expr:
    """Translate ARRAY_FLATTEN to DuckDB FLATTEN via JSON[][] and back to JSON."""
    if isinstance(expression, exp.Flatten):
        json_type = exp.DataType.build("JSON", dialect="duckdb")
        nested_json_list_type = exp.DataType.build("JSON[][]", dialect="duckdb")
        nested = exp.Cast(this=exp.Cast(this=expression.this, to=json_type), to=nested_json_list_type)
        return exp.Cast(this=exp.Anonymous(this="FLATTEN", expressions=[nested]), to=json_type.copy())
    return expression


def array_agg_within_group(expression: Expr) -> Expr:
    """Convert ARRAY_AGG(<expr>) WITHIN GROUP (ORDER BY ...) to DuckDB ARRAY_AGG(<expr> ORDER BY ...)."""
    if (
        isinstance(expression, exp.WithinGroup)
        and (agg := expression.find(exp.ArrayAgg))
        and (order := expression.expression)
    ):
        return exp.ArrayAgg(this=exp.Order(this=agg.this, expressions=order.expressions))
    return expression


def array_agg(expression: Expr) -> Expr:
    if isinstance(expression, exp.ArrayAgg) and not isinstance(expression.parent, exp.Window):
        return exp.Anonymous(this="TO_JSON", expressions=[expression])
    if isinstance(expression, exp.Window) and isinstance(expression.this, exp.ArrayAgg):
        return exp.Anonymous(this="TO_JSON", expressions=[expression])
    return expression


def object_agg(expression: Expr) -> Expr:
    """Convert OBJECT_AGG(key, value) to DuckDB TO_JSON(MAP(LIST(key) FILTER (...), LIST(val) FILTER (...)))."""
    if isinstance(expression, exp.ObjectAgg):
        key = expression.this.copy()
        value = expression.expression.copy()

        value_not_null = exp.Not(this=exp.Is(this=value.copy(), expression=exp.Null()))
        key_not_null = exp.Not(this=exp.Is(this=key.copy(), expression=exp.Null()))
        not_null = exp.And(this=key_not_null, expression=value_not_null)

        list_key = exp.Filter(this=exp.Anonymous(this="LIST", expressions=[key]), expression=exp.Where(this=not_null))
        list_val = exp.Filter(
            this=exp.Anonymous(this="LIST", expressions=[value]),
            expression=exp.Where(this=not_null.copy()),
        )
        return exp.Anonymous(this="TO_JSON", expressions=[exp.Anonymous(this="MAP", expressions=[list_key, list_val])])
    return expression


def _star_arg(expression: Expr) -> Expr | None:
    if not expression.is_star:
        return None
    star = expression.this if isinstance(expression, exp.Column) else expression
    if any(star.args.get(name) for name in _STAR_FILTERS):
        return None
    return expression


def _star_object(star: Expr, *, keep_nulls: bool) -> Expr:
    table = star.args.get("table") if isinstance(star, exp.Column) else None
    if table is not None:
        source: Expr = exp.Column(this=table.copy())
    else:
        source = exp.Anonymous(this="STRUCT_PACK", expressions=[exp.var("*COLUMNS(*)")])

    if keep_nulls:
        return exp.Anonymous(this="TO_JSON", expressions=[source])
    return exp.Anonymous(this="_fs_global.main._fs_object_construct_star", expressions=[source])


def object_construct(expression: Expr) -> Expr:
    """Convert OBJECT_CONSTRUCT / OBJECT_CONSTRUCT_KEEP_NULL to _FS_OBJECT_CONSTRUCT or TO_JSON."""
    items: list[tuple[Expr, Expr]] = []

    if isinstance(expression, exp.StarMap):
        star = _star_arg(expression.this)
        return _star_object(star, keep_nulls=False) if star else expression

    if isinstance(expression, exp.Struct):
        keep_nulls = False
        for prop in expression.expressions:
            assert isinstance(prop, exp.PropertyEQ)
            items.append((prop.left.copy(), prop.right.copy()))
    elif isinstance(expression, exp.JSONObject):
        keep_nulls = True
        if len(expression.expressions) == 1 and (star := _star_arg(expression.expressions[0])):
            return _star_object(star, keep_nulls=True)
        for kv in expression.expressions:
            assert isinstance(kv, exp.JSONKeyValue)
            items.append((kv.this.copy(), kv.expression.copy()))
    else:
        return expression

    keys: list[Expr] = []
    values: list[Expr] = []
    for key, value in items:
        if isinstance(key, exp.Identifier):
            key = exp.Literal(this=key.name, is_string=True)
        keys.append(key)
        values.append(exp.Anonymous(this="TO_JSON", expressions=[value]))

    return exp.Anonymous(
        this=_FS_OBJECT_CONSTRUCT,
        expressions=[
            exp.Array(expressions=keys),
            exp.Array(expressions=values),
            exp.true() if keep_nulls else exp.false(),
        ],
    )


def flatten(expression: Expr) -> Expr:
    """Flatten a JSON array or object via the _fs_flatten macro."""
    if isinstance(expression, (exp.Lateral, exp.TableFromRows)) and isinstance(expression.this, exp.Explode):
        input_ = (
            expression.this.this.expression if isinstance(expression.this.this, exp.Kwarg) else expression.this.this
        )
        alias = expression.args.get("alias")
        return exp.Table(this=exp.Anonymous(this="_fs_global.main._fs_flatten", expressions=[input_]), alias=alias)
    return expression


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


def json_extract_precedence(expression: Expr) -> Expr:
    """Parenthesize JSON extract operands so higher-precedence DuckDB operators bind correctly."""
    if isinstance(expression, (exp.JSONExtract, exp.JSONExtractScalar)):
        return exp.Paren(this=expression)
    return expression


def trim_cast_varchar(expression: Expr) -> Expr:
    """Snowflake's TRIM casts input to VARCHAR implicitly."""
    if not isinstance(expression, exp.Trim):
        return expression
    operand = expression.this
    if isinstance(operand, exp.Cast) and operand.to.this in (exp.DataType.Type.VARCHAR, exp.DataType.Type.TEXT):
        return expression
    return exp.Trim(
        this=exp.Cast(this=operand, to=exp.DataType(this=exp.DataType.Type.VARCHAR, nested=False, prefix=False))
    )


def try_parse_json(expression: Expr) -> Expr:
    """Convert TRY_PARSE_JSON() to TRY_CAST(... AS JSON)."""
    if isinstance(expression, exp.Anonymous) and expression.name.upper() == "TRY_PARSE_JSON":
        return exp.TryCast(
            this=expression.expressions[0],
            to=exp.DataType(this=exp.DataType.Type.JSON, nested=False),
        )
    return expression


def split(expression: Expr) -> Expr:
    """Convert output of DuckDB str_split from VARCHAR[] to JSON array to match Snowflake."""
    if isinstance(expression, exp.Split):
        return exp.Anonymous(this="to_json", expressions=[expression])
    return expression


def to_variant(expression: Expr) -> Expr:
    """Convert TO_VARIANT to TO_JSON."""
    if isinstance(expression, exp.ToVariant):
        return exp.Anonymous(this="TO_JSON", expressions=[expression.this.copy()])
    return expression
