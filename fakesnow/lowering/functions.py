"""Lowering for Snowflake scalar, aggregate, temporal, regex, and query-shape expressions."""

from __future__ import annotations

import re
from typing import cast

from sqlglot import Expr, exp

# A UTC offset in a strftime format, as sqlglot maps Snowflake's TZH:TZM (%:z) and TZHTZM (%z).
_STRFTIME_OFFSET = re.compile(r"(%:z|%z)")

# A numeric UTC offset at the end of a timestamp literal, e.g. " +09:00", " -0700", " Z".
_TIMESTAMP_OFFSET = re.compile(r"(\d)\s+([+-]\d{2}:?(?:\d{2})?|Z)$")

_TIMESTAMP_WITH_OFFSET_TYPES = (
    exp.DataType.Type.TIMESTAMPTZ,
    exp.DataType.Type.TIMESTAMPLTZ,
)

# Numeric-only aggregate functions that fail on VARCHAR in DuckDB.
NUMERIC_ONLY_AGGS: tuple[type[Expr], ...] = (
    exp.Sum,
    exp.Avg,
    exp.Variance,
    exp.Stddev,
    exp.StddevSamp,
    exp.StddevPop,
    exp.VariancePop,
    exp.Median,
)


def alias_in_join(expression: Expr) -> Expr:
    if (
        isinstance(expression, exp.Select)
        and (aliases := {e.args.get("alias"): e for e in expression.expressions if isinstance(e, exp.Alias)})
        and (joins := expression.args.get("joins"))
    ):
        for j in joins:
            if (
                (on := j.args.get("on"))
                and (col := on.this)
                and isinstance(col, exp.Column)
                and (alias := aliases.get(col.this))
                and not col.table
            ):
                col.set("this", alias.this.copy())
    return expression


def create_clone(expression: Expr) -> Expr:
    """Transform CREATE TABLE ... CLONE ... to CREATE TABLE ... AS SELECT * FROM ...."""
    if (
        isinstance(expression, exp.Create)
        and str(expression.args.get("kind")).upper() == "TABLE"
        and (clone := expression.find(exp.Clone))
    ):
        return exp.Create(
            this=expression.this,
            kind="TABLE",
            replace=expression.args.get("replace"),
            exists=expression.args.get("exists"),
            properties=expression.args.get("properties"),
            expression=exp.Select(expressions=[exp.Star()], from_=exp.From(this=clone.this)),
        )
    return expression


def drop_schema_cascade(expression: Expr) -> Expr:
    """Add CASCADE to DROP SCHEMA so DuckDB drops non-empty schemas like Snowflake."""
    if (
        isinstance(expression, exp.Drop)
        and isinstance(kind := expression.args.get("kind"), str)
        and kind.upper() == "SCHEMA"
    ):
        new = expression.copy()
        new.args["cascade"] = True
        return new
    return expression


def dateadd_date_cast(expression: Expr) -> Expr:
    """Cast result of DATEADD to DATE when adding DAY/WEEK/MONTH/YEAR to a DATE cast."""
    if (
        isinstance(expression, exp.DateAdd)
        and expression.unit is not None
        and isinstance(expression.unit.this, str)
        and expression.unit.this.upper() in {"DAY", "WEEK", "MONTH", "YEAR"}
        and isinstance(expression.this, exp.Cast)
        and expression.this.to.this == exp.DataType.Type.DATE
    ):
        return exp.Cast(
            this=expression,
            to=exp.DataType(this=exp.DataType.Type.DATE, nested=False, prefix=False),
        )
    return expression


def _trunc_as_written(expression: Expr) -> Expr:
    """Spell a DateTrunc as written (TRUNC vs DATE_TRUNC) for Snowflake projection naming."""
    if not isinstance(expression, exp.DateTrunc):
        return expression
    meta = expression.meta
    if "start" in meta and "end" in meta and meta["end"] - meta["start"] + 1 == len("DATE_TRUNC"):
        return expression
    return exp.Trunc(
        this=expression.this.transform(_trunc_as_written, copy=False),
        decimals=expression.args["unit"],
    )


def alias_date_trunc_projections(expression: Expr) -> Expr:
    """Name unaliased SELECT projections containing DATE_TRUNC/TRUNC before lowering them."""
    if isinstance(expression, exp.Select):
        for projection in expression.expressions:
            if (
                not isinstance(projection, exp.Alias)
                and not projection.is_star
                and projection.find(exp.DateTrunc, exp.TimestampTrunc)
            ):
                name = projection.transform(_trunc_as_written).sql(dialect="snowflake")
                projection.replace(exp.alias_(projection, name.upper(), quoted=True))
    return expression


def date_trunc_date(expression: Expr) -> Expr:
    """Lower DATE_TRUNC / TRUNC to _fs_date_trunc so DATE inputs return DATE."""
    if isinstance(expression, exp.Select):
        return alias_date_trunc_projections(expression)

    if not isinstance(expression, (exp.DateTrunc, exp.TimestampTrunc)):
        return expression

    input_ = expression.this
    if isinstance(input_, exp.Null):
        return input_

    return exp.Anonymous(
        this="_fs_global.main._fs_date_trunc",
        expressions=[exp.Literal.string(expression.text("unit")), input_.transform(date_trunc_date, copy=False)],
    )


def dateadd_string_literal_timestamp_cast(expression: Expr) -> Expr:
    """Snowflake's DATEADD implicitly casts string literals to TIMESTAMP."""
    if isinstance(expression, exp.DateAdd) and isinstance(expression.this, exp.Literal) and expression.this.is_string:
        new_dateadd = expression.copy()
        new_dateadd.set(
            "this",
            exp.Cast(
                this=expression.this,
                to=exp.DataType(this=exp.DataType.Type.TIMESTAMP, nested=False, prefix=False),
            ),
        )
        return new_dateadd
    return expression


def datediff_string_literal_timestamp_cast(expression: Expr) -> Expr:
    """Snowflake's DATEDIFF implicitly casts string literals to TIMESTAMP."""
    if not isinstance(expression, exp.DateDiff):
        return expression

    op1 = expression.this.copy()
    op2 = expression.expression.copy()
    if isinstance(op1, exp.Literal) and op1.is_string:
        op1 = exp.Cast(this=op1, to=exp.DataType(this=exp.DataType.Type.TIMESTAMP, nested=False, prefix=False))
    if isinstance(op2, exp.Literal) and op2.is_string:
        op2 = exp.Cast(this=op2, to=exp.DataType(this=exp.DataType.Type.TIMESTAMP, nested=False, prefix=False))

    new_datediff = expression.copy()
    new_datediff.set("this", op1)
    new_datediff.set("expression", op2)
    return new_datediff


def hex_string(expression: Expr) -> Expr:
    """Convert Snowflake X'...' HexString literals to DuckDB from_hex('...')."""
    if isinstance(expression, exp.HexString):
        return exp.Anonymous(this="from_hex", expressions=[exp.Literal.string(expression.this)])
    return expression


def haversine(expression: Expr) -> Expr:
    """Transform HAVERSINE to the _fs_haversine macro."""
    if isinstance(expression, exp.Anonymous) and expression.name.upper() == "HAVERSINE":
        return exp.Anonymous(this="_fs_global.main._fs_haversine", expressions=expression.expressions)
    return expression


def random(expression: Expr) -> Expr:
    """Convert Snowflake RANDOM() (signed 64-bit int) from DuckDB's [0, 1) double."""
    if isinstance(expression, exp.Select) and (rand := expression.find(exp.Rand)):
        new_rand = exp.Cast(
            this=exp.Paren(
                this=exp.Mul(
                    this=exp.Paren(this=exp.Sub(this=exp.Rand(), expression=exp.Literal(this="0.5", is_string=False))),
                    expression=exp.Literal(this="9223372036854775807", is_string=False),
                )
            ),
            to=exp.DataType(this=exp.DataType.Type.BIGINT, nested=False, prefix=False),
        )
        rand.replace(new_rand)
    return expression


def sample(expression: Expr) -> Expr:
    if isinstance(expression, exp.TableSample) and not expression.args.get("method"):
        expression.set("method", exp.Var(this="BERNOULLI"))
    return expression


def regex_replace(expression: Expr) -> Expr:
    """Transform Snowflake REGEXP_REPLACE to DuckDB global regex replace."""
    if isinstance(expression, exp.RegexpReplace) and isinstance(expression.expression, exp.Literal):
        if len(expression.args) > 3:
            raise NotImplementedError(
                "REGEXP_REPLACE with additional parameters (eg: <position>, <occurrence>, <parameters>)"
            )
        expression.set("expression", exp.Literal(this=expression.expression.this.replace("\\\\", "\\"), is_string=True))
        if not expression.args.get("replacement"):
            expression.set("replacement", exp.Literal(this="", is_string=True))
        expression.set("modifiers", exp.Literal(this="g", is_string=True))
    return expression


def regex_substr(expression: Expr) -> Expr:
    """Transform Snowflake REGEXP_SUBSTR to DuckDB regexp_extract_all(...)[occurrence]."""
    if isinstance(expression, exp.RegexpExtract):
        subject = expression.this
        pattern = expression.expression
        pattern.args["this"] = pattern.this.replace("\\\\", "\\")

        position = expression.args["position"] or exp.Literal(this="1", is_string=False)
        occurrence_raw = expression.args["occurrence"]
        occurrence = exp.Literal.number(int(occurrence_raw.this)) if occurrence_raw else exp.Literal.number(1)

        has_e_param = False
        if parameters := expression.args["parameters"]:
            if isinstance(parameters.this, str) and "e" in parameters.this:
                has_e_param = True
            regex_parameters = exp.Literal(this=parameters.this.replace("e", ""), is_string=True)
        else:
            regex_parameters = exp.Literal(is_string=True)

        group_num = expression.args.get("group")
        assert group_num
        if isinstance(group_num, exp.Literal) and group_num.this == "0" and has_e_param:
            group_num = exp.Literal(this="1", is_string=False)

        return exp.Bracket(
            this=exp.Anonymous(
                this="regexp_extract_all",
                expressions=[
                    exp.Bracket(this=subject, expressions=[exp.Slice(this=position)]),
                    pattern,
                    group_num,
                    regex_parameters,
                ],
            ),
            expressions=[occurrence],
            offset=1,
        )
    return expression


def to_date(expression: Expr) -> Expr:
    """Convert TO_DATE(...) to CAST(... AS DATE)."""
    if isinstance(expression, exp.Anonymous) and expression.name.upper() == "TO_DATE":
        return exp.Cast(
            this=expression.expressions[0],
            to=exp.DataType(this=exp.DataType.Type.DATE, nested=False, prefix=False),
        )
    return expression


def get_to_number_args(e: exp.ToNumber) -> tuple[Expr | None, Expr | None, Expr | None]:
    arg_format = e.args.get("format")
    arg_precision = e.args.get("precision")
    arg_scale = e.args.get("scale")

    _format = None
    _precision = None
    _scale = None

    if arg_format:
        if arg_format.is_string:
            _format = arg_format
            if arg_precision:
                _precision = arg_precision
                if arg_scale:
                    _scale = arg_scale
        else:
            _precision = arg_format
            if arg_precision:
                _scale = arg_precision
    elif arg_precision:
        _precision = arg_precision
        if arg_scale:
            _scale = arg_scale

    return _format, _precision, _scale


def to_decimal(expression: Expr) -> Expr:
    """Transform TO_DECIMAL / TO_NUMBER / TO_NUMERIC (and TRY_* variants) to CAST/TRY_CAST."""
    if isinstance(expression, exp.ToNumber):
        format_, precision, scale = get_to_number_args(expression)
        if format_:
            raise NotImplementedError(f"{expression.this} with format argument")
        precision = precision or exp.Literal(this="38", is_string=False)
        scale = scale or exp.Literal(this="0", is_string=False)
        cast_class = exp.TryCast if expression.args.get("safe") else exp.Cast
        return cast_class(
            this=expression.this,
            to=exp.DataType(this=exp.DataType.Type.DECIMAL, expressions=[precision, scale], nested=False, prefix=False),
        )
    return expression


def to_timestamp(expression: Expr) -> Expr:
    """Transform TO_TIMESTAMP, TO_TIMESTAMP_NTZ, and timestamp casts to _fs_to_timestamp."""
    default_scale = exp.Literal(this="0", is_string=False)
    if isinstance(expression, exp.UnixToTime):
        return exp.Anonymous(
            this="_fs_global.main._fs_to_timestamp",
            expressions=[expression.this, expression.args.get("scale") or default_scale],
        )
    if isinstance(expression, exp.Anonymous) and expression.name.upper() in ("TO_TIMESTAMP", "TO_TIMESTAMP_NTZ"):
        return exp.Anonymous(
            this="_fs_global.main._fs_to_timestamp", expressions=[*expression.expressions, default_scale]
        )
    if isinstance(expression, exp.Cast) and expression.to.this in (
        exp.DataType.Type.TIMESTAMP,
        exp.DataType.Type.TIMESTAMPNTZ,
    ):
        return exp.Anonymous(this="_fs_global.main._fs_to_timestamp", expressions=[expression.this, default_scale])
    return expression


def to_char_tz_offset(expression: Expr) -> Expr:
    """Format target zone's UTC offset when formatting CONVERT_TIMEZONE(<target_tz>, <ts>)."""
    if not (
        isinstance(expression, exp.TimeToStr)
        and isinstance(convert := expression.this, exp.ConvertTimezone)
        and not convert.args.get("source_tz")
        and isinstance(fmt := expression.args.get("format"), exp.Literal)
        and fmt.is_string
    ):
        return expression

    chunks = _STRFTIME_OFFSET.split(fmt.this)
    if len(chunks) == 1:
        return expression

    target_tz = convert.args["target_tz"]
    ts = exp.cast(convert.args["timestamp"], exp.DataType.Type.TIMESTAMPTZ)
    local = exp.ConvertTimezone(target_tz=target_tz.copy(), timestamp=ts.copy())

    parts: list[Expr] = [
        exp.Anonymous(
            this="_fs_global.main._fs_tz_offset",
            expressions=[ts.copy(), target_tz.copy(), exp.Literal.string(":" if chunk == "%:z" else "")],
        )
        if chunk in ("%:z", "%z")
        else exp.TimeToStr(this=local.copy(), format=exp.Literal.string(chunk))
        for chunk in chunks
        if chunk
    ]
    result = parts[0]
    for part in parts[1:]:
        result = exp.DPipe(this=result, expression=part)
    return result


def values_columns(expression: Expr) -> Expr:
    """Name unnamed VALUES columns COLUMN1, COLUMN2, ... to match Snowflake."""
    if (
        isinstance(expression, exp.Values)
        and not expression.alias
        and expression.find_ancestor(exp.Select)
        and (values := expression.find(exp.Tuple))
    ):
        columns = [exp.Identifier(this=f"COLUMN{i + 1}", quoted=True) for i in range(len(values.expressions))]
        expression.set("alias", exp.TableAlias(this=exp.Identifier(this="_", quoted=False), columns=columns))
    return expression


def _is_sha256_length(length: Expr | None) -> bool:
    return isinstance(length, exp.Literal) and str(length.this) == "256"


def _sha256_expr(argument: Expr) -> Expr:
    return exp.Anonymous(this="SHA256", expressions=[argument.copy()])


def _sha256_binary_expr(argument: Expr) -> Expr:
    return exp.Unhex(this=_sha256_expr(argument))


def _rewrite_sha_call(
    argument: Expr,
    length: Expr | None,
    fallback_name: str,
    *,
    binary: bool = False,
) -> Expr:
    length = length or exp.Literal.number(256)
    if _is_sha256_length(length):
        return _sha256_binary_expr(argument) if binary else _sha256_expr(argument)
    return exp.Anonymous(this=fallback_name, expressions=[argument.copy(), length.copy()])


def _rewrite_anonymous_sha(expression: exp.Anonymous, name: str, *, binary: bool = False) -> Expr:
    if expression.this.upper() != name or not expression.expressions:
        return expression
    if len(expression.expressions) == 1 or (
        len(expression.expressions) == 2 and _is_sha256_length(expression.expressions[1])
    ):
        argument = expression.expressions[0]
        return _sha256_binary_expr(argument) if binary else _sha256_expr(argument)
    return expression


def sha256(expression: Expr) -> Expr:
    """Convert SHA2 / SHA2_HEX to SHA256() and SHA2_BINARY to UNHEX(SHA256())."""
    if isinstance(expression, exp.SHA2):
        return _rewrite_sha_call(expression.this, expression.args.get("length"), "SHA2")
    if isinstance(expression, exp.SHA2Digest):
        return _rewrite_sha_call(expression.this, expression.args.get("length"), "SHA2_BINARY", binary=True)
    if isinstance(expression, exp.Anonymous) and expression.this.upper() == "SHA2_HEX":
        return _rewrite_anonymous_sha(expression, "SHA2_HEX")
    if isinstance(expression, exp.Anonymous) and expression.this.upper() == "SHA2_BINARY":
        return _rewrite_anonymous_sha(expression, "SHA2_BINARY", binary=True)
    return expression


def sequence_nextval(expression: Expr) -> Expr:
    """Transform Snowflake sequence_name.nextval to DuckDB nextval('sequence_name')."""
    if (
        isinstance(expression, exp.Column)
        and isinstance(expression.this, exp.Identifier)
        and expression.this.this.upper() == "NEXTVAL"
        and expression.table
    ):
        nextval = exp.Anonymous(this="nextval", expressions=[exp.Literal(this=expression.table, is_string=True)])
        if isinstance(expression.parent, exp.Alias):
            return nextval
        return exp.Alias(this=nextval, alias=exp.Identifier(this="NEXTVAL", quoted=False))
    return expression


def _numeric_agg_col_name(expression: Expr, arg: Expr) -> str | None:
    function_name: str | None = None
    if isinstance(expression, exp.Sum):
        function_name = "SUM"
    elif isinstance(expression, exp.Avg):
        function_name = "AVG"
    elif isinstance(expression, exp.Variance):
        function_name = "VARIANCE"
    elif isinstance(expression, exp.StddevSamp):
        function_name = "STDDEV_SAMP"
    elif isinstance(expression, exp.StddevPop):
        function_name = "STDDEV_POP"
    elif isinstance(expression, exp.Stddev):
        start = cast(int | None, expression.meta.get("start"))
        end = cast(int | None, expression.meta.get("end"))
        function_name = "STDDEV_SAMP" if start is not None and end is not None and end - start + 1 == 11 else "STDDEV"
    elif isinstance(expression, exp.VariancePop):
        function_name = "VARIANCE_POP"
    elif isinstance(expression, exp.Median):
        function_name = "MEDIAN"

    if function_name is None:
        return None
    return f"{function_name}({arg.sql(dialect='snowflake').upper()})"


def _wrap_to_numeric(arg: Expr) -> Expr:
    if isinstance(arg, (exp.Cast, exp.TryCast)):
        return arg
    return exp.Anonymous(this="_fs_global.main._fs_to_numeric", expressions=[arg])


def numeric_agg_implicit_cast(expression: Expr) -> Expr:
    """Wrap numeric-only aggregate arguments with _fs_to_numeric(...)."""
    if isinstance(expression, NUMERIC_ONLY_AGGS):
        arg = expression.this
        col_name = None if isinstance(expression.parent, exp.Alias) else _numeric_agg_col_name(expression, arg)
        if isinstance(arg, exp.Distinct):
            arg.set("expressions", [_wrap_to_numeric(expr) for expr in arg.expressions])
        else:
            expression.set("this", _wrap_to_numeric(arg))
        if col_name and isinstance(expression.parent, exp.Select):
            return exp.alias_(expression, col_name, quoted=True)
    return expression


def timestamp_offsets(expression: Expr) -> Expr:
    """Drop space before numeric UTC offset in TIMESTAMPTZ/TIMESTAMPLTZ string literals."""
    if (
        isinstance(expression, exp.Cast)
        and expression.to.this in _TIMESTAMP_WITH_OFFSET_TYPES
        and isinstance(expression.this, exp.Literal)
        and expression.this.is_string
    ):
        literal = expression.this
        collapsed = _TIMESTAMP_OFFSET.sub(r"\1\2", literal.this)
        if collapsed != literal.this:
            literal.set("this", collapsed)
    return expression
