"""AST lowering for Snowflake expressions that interact across passes or with catalog binding."""

from __future__ import annotations

from sqlglot import Expr, exp

# Numeric-only aggregate functions that fail on VARCHAR in DuckDB -> Snowflake SQL name.
NUMERIC_ONLY_AGGS: dict[type[Expr], str] = {
    exp.Sum: "SUM",
    exp.Avg: "AVG",
    exp.Variance: "VARIANCE",
    exp.Stddev: "STDDEV",
    exp.StddevSamp: "STDDEV_SAMP",
    exp.StddevPop: "STDDEV_POP",
    exp.VariancePop: "VARIANCE_POP",
    exp.Median: "MEDIAN",
}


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
    if not isinstance(expression, (exp.DateTrunc, exp.TimestampTrunc)):
        return expression

    input_ = expression.this
    if isinstance(input_, exp.Null):
        return input_

    return exp.Anonymous(
        this="_fs_global.main._fs_date_trunc",
        expressions=[exp.Literal.string(expression.text("unit")), input_.transform(date_trunc_date, copy=False)],
    )


def to_date(expression: Expr) -> Expr:
    """Convert TO_DATE(...) to CAST(... AS DATE)."""
    if isinstance(expression, exp.Anonymous) and expression.name.upper() == "TO_DATE":
        return exp.Cast(
            this=expression.expressions[0],
            to=exp.DataType(this=exp.DataType.Type.DATE, nested=False, prefix=False),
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


def _wrap_to_numeric(arg: Expr) -> Expr:
    if isinstance(arg, (exp.Cast, exp.TryCast, exp.ToNumber)):
        return arg
    return exp.Anonymous(this="_fs_global.main._fs_to_numeric", expressions=[arg])


def numeric_agg_implicit_cast(expression: Expr) -> Expr:
    """Wrap numeric-only aggregate arguments with _fs_to_numeric(...)."""
    if (fn_name := NUMERIC_ONLY_AGGS.get(type(expression))) is None:
        return expression
    arg = expression.this
    if isinstance(expression, exp.Stddev):
        start, end = expression.meta.get("start"), expression.meta.get("end")
        if isinstance(start, int) and isinstance(end, int) and end - start + 1 == 11:
            fn_name = "STDDEV_SAMP"
    col_name = (
        None if isinstance(expression.parent, exp.Alias) else f"{fn_name}({arg.sql(dialect='snowflake').upper()})"
    )
    if isinstance(arg, exp.Distinct):
        arg.set("expressions", [_wrap_to_numeric(expr) for expr in arg.expressions])
    else:
        expression.set("this", _wrap_to_numeric(arg))
    if col_name and isinstance(expression.parent, exp.Select):
        return exp.alias_(expression, col_name, quoted=True)
    return expression
