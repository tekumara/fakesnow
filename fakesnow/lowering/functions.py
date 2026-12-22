"""AST lowering for Snowflake expressions with cross-pass, catalog, or DuckDB target-IR interactions."""

from __future__ import annotations

from sqlglot import Expr, exp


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


_TZ_FUNC_TYPES: dict[str, exp.DataType.Type] = {
    "TO_TIMESTAMP_LTZ": exp.DataType.Type.TIMESTAMPLTZ,
    "TO_TIMESTAMP_TZ": exp.DataType.Type.TIMESTAMPTZ,
    "TRY_TO_TIMESTAMP_LTZ": exp.DataType.Type.TIMESTAMPLTZ,
    "TRY_TO_TIMESTAMP_TZ": exp.DataType.Type.TIMESTAMPTZ,
}


def to_timestamp(expression: Expr) -> Expr:
    """Transform TO_TIMESTAMP, TO_TIMESTAMP_NTZ/LTZ/TZ, and timestamp casts to timestamp macros."""
    default_scale = exp.Literal(this="0", is_string=False)
    if isinstance(expression, exp.UnixToTime):
        args = [expression.this, expression.args.get("scale") or default_scale]
        target_type = expression.args.get("target_type")
        if isinstance(target_type, exp.DataType) and target_type.this in (
            exp.DataType.Type.TIMESTAMPLTZ,
            exp.DataType.Type.TIMESTAMPTZ,
        ):
            return exp.Cast(
                this=exp.Anonymous(this="_fs_global.main._fs_to_timestamptz", expressions=args),
                to=exp.DataType(this=target_type.this),
            )
        return exp.Anonymous(this="_fs_global.main._fs_to_timestamp", expressions=args)
    if isinstance(expression, exp.Anonymous):
        name = expression.name.upper()
        if name in ("TO_TIMESTAMP", "TO_TIMESTAMP_NTZ"):
            return exp.Anonymous(
                this="_fs_global.main._fs_to_timestamp", expressions=[*expression.expressions, default_scale]
            )
        if dtype := _TZ_FUNC_TYPES.get(name):
            if name.startswith("TRY_"):
                if not expression.expressions:
                    return expression
                return exp.TryCast(
                    this=exp.Anonymous(
                        this="_fs_global.main._fs_try_to_timestamptz",
                        expressions=[*expression.expressions, default_scale],
                    ),
                    to=exp.DataType(this=dtype),
                )
            return exp.Cast(
                this=exp.Anonymous(
                    this="_fs_global.main._fs_to_timestamptz",
                    expressions=[*expression.expressions, default_scale],
                ),
                to=exp.DataType(this=dtype),
            )
    if (
        isinstance(expression, exp.TryCast)
        and expression.to.this in (exp.DataType.Type.TIMESTAMPLTZ, exp.DataType.Type.TIMESTAMPTZ)
        and not (
            isinstance(expression.this, exp.Anonymous)
            and expression.this.name.lower() == "_fs_global.main._fs_try_to_timestamptz"
        )
    ):
        return exp.TryCast(
            this=exp.Anonymous(
                this="_fs_global.main._fs_try_to_timestamptz",
                expressions=[expression.this, default_scale],
            ),
            to=exp.DataType(this=expression.to.this),
        )
    if isinstance(expression, exp.Cast) and expression.to.this in (
        exp.DataType.Type.TIMESTAMP,
        exp.DataType.Type.TIMESTAMPNTZ,
    ):
        return exp.Anonymous(this="_fs_global.main._fs_to_timestamp", expressions=[expression.this, default_scale])
    return expression
