from __future__ import annotations

import re
from pathlib import Path
from string import Template
from typing import cast

import snowflake.connector.errors
import sqlglot
from duckdb import DuckDBPyConnection
from sqlglot import Expr, exp

from fakesnow.expr import decode_ident, encode_ident, sql_decode
from fakesnow.params import MutableParams, pop_qmark_param
from fakesnow.variables import Variables

SUCCESS_NOP = sqlglot.parse_one("SELECT 'Statement executed successfully.' as status")

# the version fakesnow reports as the snowflake server version, both from CURRENT_VERSION() and in
# the login response. clients gate on the major version, eg: flyway won't run below snowflake 3.
SERVER_VERSION = "10.0.0"


def alias_in_join(expression: Expr) -> Expr:
    if (
        isinstance(expression, exp.Select)
        and (aliases := {e.args.get("alias"): e for e in expression.expressions if isinstance(e, exp.Alias)})
        and (joins := expression.args.get("joins"))
    ):
        j: exp.Join
        for j in joins:
            if (
                (on := j.args.get("on"))
                and (col := on.this)
                and (isinstance(col, exp.Column))
                and (alias := aliases.get(col.this))
                # don't rewrite col with table identifier
                and not col.table
            ):
                col.set("this", alias.this.copy())

    return expression


def alias_in_where(expression: Expr) -> Expr:
    """Inline OBJECT_CONSTRUCT aliases in WHERE clauses.

    DuckDB 2.0 rejects references to aliases whose expression expands to an aggregate macro.
    """
    if isinstance(expression, exp.Select) and (where := expression.args.get("where")):
        aliases = {e.alias: e.this for e in expression.expressions if isinstance(e, exp.Alias)}
        for column in where.find_all(exp.Column):
            if (
                not column.table
                and (alias := aliases.get(column.name))
                and any(function.name.upper() == "_FS_OBJECT_CONSTRUCT" for function in alias.find_all(exp.Anonymous))
            ):
                column.replace(alias.copy())
    return expression


# Array expressions that return a DuckDB LIST, mapped to the arg keys that expect a DuckDB LIST.
_LIST_RETURNING_ARGS: dict[type[Expr], tuple[str, ...]] = {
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

# All expressions that consume a DuckDB LIST, mapped to the arg keys that expect a DuckDB LIST.
_LIST_ARG_KEYS: dict[type[Expr], tuple[str, ...]] = {
    **_LIST_RETURNING_ARGS,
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

    if isinstance(parent, exp.Anonymous) and parent.name.upper() == "_FS_OBJECT_CONSTRUCT":
        return True

    return node.arg_key in _LIST_ARG_KEYS.get(type(parent), ())


def array_construct_etc(expression: Expr) -> Expr:
    """Convert DuckDB LIST-producing array expressions to JSON outside LIST argument positions.

    ARRAY_CONSTRUCT / [...] becomes json_array(...) so heterogeneous elements are supported.
    Other list-returning array functions (eg: ARRAY_CONSTRUCT_COMPACT, ARRAY_CAT, ARRAY_SLICE)
    are cast to JSON. Expressions passed directly to a LIST-consuming array function stay as
    DuckDB LISTs so those functions can compose.
    """
    if not (
        isinstance(expression, exp.Array)
        or type(expression) in _LIST_RETURNING_ARGS
        or (
            isinstance(expression, exp.GenerateSeries)
            and not isinstance(expression.parent, (exp.From, exp.Join, exp.Table, exp.TableFromRows, exp.Unnest))
        )
    ) or _is_list_arg(expression):
        return expression

    for child in list(expression.iter_expressions()):
        if (transformed := child.transform(array_construct_etc, copy=False)) is not child:
            child.replace(transformed)

    if isinstance(expression, exp.Array):
        return exp.Anonymous(this="json_array", expressions=expression.expressions)
    return exp.Cast(this=expression, to=exp.DataType(this=exp.DataType.Type.JSON, nested=False))


def array_size(expression: Expr) -> Expr:
    if isinstance(expression, exp.ArraySize):
        # return null if not json array
        jal = exp.Anonymous(this="json_array_length", expressions=[expression.this])
        is_json_array = exp.EQ(
            this=exp.Anonymous(this="json_type", expressions=[expression.this.copy()]),
            expression=exp.Literal(this="ARRAY", is_string=True),
        )
        return exp.Case(ifs=[exp.If(this=is_json_array, true=jal)])

    return expression


def array_flatten(expression: Expr) -> Expr:
    """Translate ARRAY_FLATTEN to DuckDB and return the flattened array as JSON.

    DuckDB's FLATTEN requires a LIST of LISTs. In fakesnow, a nested array may be a DuckDB list literal or JSON from
    ARRAY_AGG. Cast either form to a nested list of JSON, flatten it, and cast the result back to JSON.

    See https://docs.snowflake.com/en/sql-reference/functions/array_flatten
    """
    if isinstance(expression, exp.Flatten):
        json_type = exp.DataType.build("JSON", dialect="duckdb")
        nested_json_list_type = exp.DataType.build("JSON[][]", dialect="duckdb")

        # cast JSON array values into a LIST of LISTs for DuckDB's FLATTEN
        nested = exp.Cast(this=exp.Cast(this=expression.this, to=json_type), to=nested_json_list_type)

        return exp.Cast(this=exp.Anonymous(this="FLATTEN", expressions=[nested]), to=json_type.copy())

    return expression


def array_agg(expression: Expr) -> Expr:
    if isinstance(expression, exp.ArrayAgg) and not isinstance(expression.parent, exp.Window):
        return exp.Anonymous(this="TO_JSON", expressions=[expression])

    if isinstance(expression, exp.Window) and isinstance(expression.this, exp.ArrayAgg):
        return exp.Anonymous(this="TO_JSON", expressions=[expression])

    return expression


def object_agg(expression: Expr) -> Expr:
    """Convert OBJECT_AGG(key, value) to DuckDB equivalent.

    Snowflake's OBJECT_AGG aggregates key-value pairs into a JSON object, skipping rows
    where the key or value is NULL.

    See https://docs.snowflake.com/en/sql-reference/functions/object_agg
    """
    if isinstance(expression, exp.ObjectAgg):
        key = expression.this.copy()
        value = expression.expression.copy()

        value_not_null = exp.Not(this=exp.Is(this=value.copy(), expression=exp.Null()))
        key_not_null = exp.Not(this=exp.Is(this=key.copy(), expression=exp.Null()))
        not_null = exp.And(this=key_not_null, expression=value_not_null)

        list_key = exp.Filter(
            this=exp.Anonymous(this="LIST", expressions=[key]),
            expression=exp.Where(this=not_null),
        )
        list_val = exp.Filter(
            this=exp.Anonymous(this="LIST", expressions=[value]),
            expression=exp.Where(this=not_null.copy()),
        )

        map_expr = exp.Anonymous(this="MAP", expressions=[list_key, list_val])
        return exp.Anonymous(this="TO_JSON", expressions=[map_expr])

    return expression


def array_agg_within_group(expression: Expr) -> Expr:
    """Convert ARRAY_AGG(<expr>) WITHIN GROUP (<order-by-clause>) to ARRAY_AGG( <expr> <order-by-clause> )
    Snowflake uses ARRAY_AGG(<expr>) WITHIN GROUP (ORDER BY <order-by-clause>)
    to order the array, but DuckDB uses ARRAY_AGG( <expr> <order-by-clause> ).
    See;
        - https://docs.snowflake.com/en/sql-reference/functions/array_agg
        - https://duckdb.org/docs/sql/aggregates.html#order-by-clause-in-aggregate-functions
    Note; Snowflake has following restriction;
            If you specify DISTINCT and WITHIN GROUP, both must refer to the same column.
          Transformation does not handle this restriction.
    """
    if (
        isinstance(expression, exp.WithinGroup)
        and (agg := expression.find(exp.ArrayAgg))
        and (order := expression.expression)
    ):
        return exp.ArrayAgg(
            this=exp.Order(
                this=agg.this,
                expressions=order.expressions,
            )
        )

    return expression


def create_clone(expression: Expr) -> Expr:
    """Transform create table clone to create table as select."""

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
            expression=exp.Select(
                expressions=[
                    exp.Star(),
                ],
                from_=exp.From(this=clone.this),
            ),
        )
    return expression


def current_version(expression: Expr) -> Expr:
    """Return a Snowflake-compatible server version string instead of the DuckDB version.

    Needed by sqlalchemy.
    """

    if isinstance(expression, exp.CurrentVersion):
        return exp.Literal(this=SERVER_VERSION, is_string=True)

    return expression


def current_database_schema(
    expression: Expr,
    *,
    database_set: bool = True,
    schema_set: bool = True,
) -> Expr:
    """Decode Plane-16 PUA identifiers returned by DuckDB's current_database()/current_schema()."""

    if isinstance(expression, exp.CurrentDatabase):
        fn = "current_database()"
        is_set = database_set
    elif isinstance(expression, exp.CurrentSchema):
        fn = "current_schema()"
        is_set = schema_set
    else:
        return expression

    # DuckDB returns 'memory'/'main' when no database/schema is active; Snowflake returns NULL.
    value: Expr = (
        sqlglot.parse_one(sql_decode(fn), read="duckdb") if is_set else exp.cast(exp.Null(), exp.DataType.Type.VARCHAR)
    )
    if isinstance(expression.parent, exp.Select):
        return exp.Alias(this=value, alias=exp.Identifier(this=fn, quoted=True))
    return value


def _unwrap_parens(expression: Expr) -> Expr:
    while isinstance(expression, exp.Paren):
        expression = expression.this
    return expression


def _meta_token_len(expression: Expr) -> int | None:
    start = cast(int | None, expression.meta.get("start"))
    end = cast(int | None, expression.meta.get("end"))
    return end - start + 1 if start is not None and end is not None else None


def _expr_as_written(expression: Expr) -> Expr:
    """Restore Snowflake function spellings that sqlglot normalizes when parsing."""
    if isinstance(expression, exp.DateTrunc):
        res = _trunc_as_written(expression)
        if res is not expression:
            res.set("this", res.this.transform(_expr_as_written, copy=False))
        return res
    if isinstance(expression, exp.Stddev) and _meta_token_len(expression) == len("STDDEV_SAMP"):
        return exp.StddevSamp(this=expression.this.transform(_expr_as_written, copy=False))
    if isinstance(expression, exp.Array) and _meta_token_len(expression) == len("ARRAY_CONSTRUCT"):
        return exp.Anonymous(
            this="ARRAY_CONSTRUCT",
            expressions=[e.transform(_expr_as_written, copy=False) for e in expression.expressions],
        )
    if isinstance(expression, exp.CurrentDate) and expression.meta:
        return exp.Anonymous(this="CURRENT_DATE", expressions=[])
    if isinstance(expression, exp.Localtime) and expression.meta:
        return exp.Anonymous(this="CURRENT_TIME", expressions=[])
    return expression


def unaliased_expression_headers(expression: Expr) -> Expr:
    """Alias unaliased SELECT expressions using Snowflake's uppercased header format.

    DuckDB wraps unaliased binary expressions in outer parentheses and preserves lowercase
    quoted identifiers (e.g. ``("id" + 1)``), and exposes rewritten DuckDB function names.
    Snowflake formats unaliased expression headers without extra outer parentheses and
    uppercases the expression text (e.g. ``"ID" + 1``), while keeping bare/parenthesized
    column names as-is.
    """
    if isinstance(expression, exp.Select) and not expression.find_ancestor(exp.Copy, exp.Insert):
        for projection in expression.expressions:
            if isinstance(projection, exp.Alias) or projection.is_star:
                continue
            inner = _unwrap_parens(projection)
            # Bare columns keep their identifier casing; standalone CURRENT_DATABASE()/CURRENT_SCHEMA()
            # are aliased by current_database_schema to preserve existing lowercase header expectations.
            if isinstance(inner, (exp.Column, exp.CurrentDatabase, exp.CurrentSchema)):
                continue
            # Bare niladic keywords (e.g. CURRENT_DATE without parens) keep DuckDB's header and avoid
            # lateral-alias collisions with other projections in the same SELECT list.
            if isinstance(inner, (exp.CurrentDate, exp.Localtime, exp.CurrentTimestamp)) and not inner.meta:
                continue
            header = projection.transform(_expr_as_written, copy=True).sql(dialect="snowflake").upper()
            projection.replace(exp.alias_(projection, header, quoted=True))

    return expression


# TODO: move this into a Dialect as a transpilation
def create_database(expression: Expr, db_path: Path | None = None) -> Expr:
    """Transform create database to attach database.

    Example:
        >>> import sqlglot
        >>> sqlglot.parse_one("CREATE database foo").transform(create_database).sql()
        'ATTACH DATABASE ':memory:' as foo'
    Args:
        expression (Expr): the expression that will be transformed.

    Returns:
        Expr: The transformed expression, with the database name stored in the create_db_name arg.
    """

    if isinstance(expression, exp.Create) and str(expression.args.get("kind")).upper() == "DATABASE":
        ident = expression.find(exp.Identifier)
        assert ident, f"No identifier in {expression.sql}"
        db_name = ident.this
        db_file = f"{db_path / db_name}.db" if db_path else ":memory:"

        if_not_exists = "IF NOT EXISTS " if expression.args.get("exists") else ""

        as_name = f'"{db_name}"' if ident.quoted else db_name
        return exp.Command(
            this="ATTACH",
            expression=exp.Literal(this=f"{if_not_exists}DATABASE '{db_file}' AS {as_name}", is_string=True),
            create_db_name=db_name,
        )

    return expression


SQL_DESCRIBE_TABLE = Template(
    f"""
SELECT
    column_name AS "name",
    CASE WHEN data_type = 'NUMBER' THEN 'NUMBER(' || numeric_precision || ',' || numeric_scale || ')'
         WHEN data_type = 'TEXT' THEN 'VARCHAR(' || coalesce(character_maximum_length,16777216)  || ')'
         WHEN data_type = 'TIMESTAMP_NTZ' THEN 'TIMESTAMP_NTZ(9)'
         WHEN data_type = 'TIMESTAMP_TZ' THEN 'TIMESTAMP_TZ(9)'
         WHEN data_type = 'TIME' THEN 'TIME(9)'
         WHEN data_type = 'BINARY' THEN 'BINARY(8388608)'
        ELSE data_type END AS "type",
    'COLUMN' AS "kind",
    CASE WHEN is_nullable = 'YES' THEN 'Y' ELSE 'N' END AS "null?",
    column_default AS "default",
    CASE WHEN c.pk THEN 'Y' ELSE 'N' END AS "primary key",
    CASE WHEN c.uq THEN 'Y' ELSE 'N' END AS "unique key",
    NULL::VARCHAR AS "check",
    NULL::VARCHAR AS "expression",
    NULL::VARCHAR AS "comment",
    NULL::VARCHAR AS "policy name",
    NULL::JSON AS "privacy domain",
FROM ${{source}}
LEFT JOIN (
    SELECT
        {sql_decode("col")} AS col,
        bool_or(constraint_type = 'PRIMARY KEY') AS pk,
        bool_or(constraint_type = 'UNIQUE') AS uq
    FROM duckdb_constraints(), UNNEST(constraint_column_names) AS u(col)
    WHERE database_name = ${{constraint_catalog}}
      AND schema_name = ${{constraint_schema}}
      AND table_name = ${{constraint_table}}
      AND constraint_type IN ('PRIMARY KEY', 'UNIQUE')
    GROUP BY col
) c ON c.col = column_name
WHERE table_catalog = ${{catalog}} AND table_schema = ${{schema}} AND table_name = ${{table}}
ORDER BY ordinal_position
"""
)


def describe_table_sql(
    catalog: str | None,
    schema: str | None,
    table: str,
    *,
    source: str = "_fs_information_schema._fs_columns",
    constraint_target: tuple[str, str, str] | None = None,
) -> str:
    c_catalog, c_schema, c_table = constraint_target or (catalog or "", schema or "", table)
    return SQL_DESCRIBE_TABLE.substitute(
        source=source,
        catalog=exp.Literal.string(decode_ident(catalog or "")).sql(dialect="duckdb"),
        schema=exp.Literal.string(decode_ident(schema or "")).sql(dialect="duckdb"),
        table=exp.Literal.string(decode_ident(table)).sql(dialect="duckdb"),
        constraint_catalog=exp.Literal.string(c_catalog).sql(dialect="duckdb"),
        constraint_schema=exp.Literal.string(c_schema).sql(dialect="duckdb"),
        constraint_table=exp.Literal.string(c_table).sql(dialect="duckdb"),
    )


SQL_DESCRIBE_INFO_SCHEMA = Template(
    """
SELECT
    column_name AS "name",
    column_type as "type",
    'COLUMN' AS "kind",
    CASE WHEN "null" = 'YES' THEN 'Y' ELSE 'N' END AS "null?",
    NULL::VARCHAR AS "default",
    'N' AS "primary key",
    'N' AS "unique key",
    NULL::VARCHAR AS "check",
    NULL::VARCHAR AS "expression",
    NULL::VARCHAR AS "comment",
    NULL::VARCHAR AS "policy name",
    NULL::JSON AS "privacy domain",
FROM (DESCRIBE ${view})
"""
)


def describe_table(expression: Expr, current_database: str | None = None, current_schema: str | None = None) -> Expr:
    """Redirect to the information_schema._fs_columns to match snowflake.

    See https://docs.snowflake.com/en/sql-reference/sql/desc-table
    """

    if (
        isinstance(expression, exp.Describe)
        and (kind := expression.args.get("kind"))
        and isinstance(kind, str)
        and kind.upper() in ("TABLE", "VIEW")
        and (table := expression.find(exp.Table))
    ):
        catalog = table.catalog or current_database
        schema = table.db or current_schema

        if schema == "_FS_INFORMATION_SCHEMA":
            # describing an information_schema view
            # (schema already transformed from information_schema -> _fs_information_schema)
            return sqlglot.parse_one(SQL_DESCRIBE_INFO_SCHEMA.substitute(view=f"{schema}.{table.name}"), read="duckdb")

        return sqlglot.parse_one(
            describe_table_sql(catalog, schema, table.name),
            read="duckdb",
        )

    return expression


def drop_schema_cascade(expression: Expr) -> Expr:  #
    """Drop schema cascade.

    By default duckdb won't delete a schema if it contains tables, whereas snowflake will.
    So we add the cascade keyword to mimic snowflake's behaviour.

    Example:
        >>> import sqlglot
        >>> sqlglot.parse_one("DROP SCHEMA schema1").transform(remove_comment).sql()
        'DROP SCHEMA schema1 cascade'
    Args:
        expression (Expr): the expression that will be transformed.

    Returns:
        Expr: The transformed expression.
    """

    if (
        not isinstance(expression, exp.Drop)
        or not (kind := expression.args.get("kind"))
        or not isinstance(kind, str)
        or kind.upper() != "SCHEMA"
    ):
        return expression

    new = expression.copy()
    new.args["cascade"] = True
    return new


def dateadd_date_cast(expression: Expr) -> Expr:
    """Cast result of DATEADD to DATE if the given expression is a cast to DATE
       and unit is either DAY, WEEK, MONTH or YEAR to mimic Snowflake's DATEADD
       behaviour.

    Snowflake;
        SELECT DATEADD(DAY, 3, '2023-03-03'::DATE) as D;
            D: 2023-03-06 (DATE)
    DuckDB;
        SELECT CAST('2023-03-03' AS DATE) + INTERVAL 3 DAY AS D
            D: 2023-03-06 00:00:00 (TIMESTAMP)
    """

    if not isinstance(expression, exp.DateAdd):
        return expression

    if expression.unit is None:
        return expression

    if not isinstance(expression.unit.this, str):
        return expression

    if (unit := expression.unit.this.upper()) and unit.upper() not in {"DAY", "WEEK", "MONTH", "YEAR"}:
        return expression

    if not isinstance(expression.this, exp.Cast):
        return expression

    if expression.this.to.this != exp.DataType.Type.DATE:
        return expression

    return exp.Cast(
        this=expression,
        to=exp.DataType(this=exp.DataType.Type.DATE, nested=False, prefix=False),
    )


def date_trunc_date(expression: Expr) -> Expr:
    """Return a DATE from DATE_TRUNC and TRUNC when the input is a DATE.

    Snowflake returns the input's type, see https://docs.snowflake.com/en/sql-reference/functions/date_trunc
    and https://docs.snowflake.com/en/sql-reference/functions/trunc2. DuckDB returns a TIMESTAMP for a DATE.

    When the input's type isn't known until the query is bound, eg: a column, the _fs_date_trunc macro
    casts the result to DATE if the input is one.

    Example:
        >>> import sqlglot
        >>> sqlglot.parse_one("SELECT DATE_TRUNC('month', d) FROM t", read="snowflake").transform(
        ...     date_trunc_date
        ... ).sql(dialect="duckdb")
        'SELECT _FS_GLOBAL.MAIN._FS_DATE_TRUNC(\'MONTH\', d) AS "DATE_TRUNC(\'MONTH\', D)" FROM t'
    """
    if isinstance(expression, exp.Select):
        for projection in expression.expressions:
            if (
                not isinstance(projection, exp.Alias)
                # a star, eg: * REPLACE (DATE_TRUNC(...) AS d), names each of its columns itself
                and not projection.is_star
                and projection.find(exp.DateTrunc, exp.TimestampTrunc)
            ):
                # Name the projection as Snowflake does, the upper-cased expression, before the call is replaced.
                # Otherwise the name would be the macro call, or "NULL" for each untyped NULL, and dict-based row
                # fetching would lose columns.
                name = projection.transform(_trunc_as_written).sql(dialect="snowflake")
                projection.replace(exp.alias_(projection, name.upper(), quoted=True))
        return expression

    if not isinstance(expression, (exp.DateTrunc, exp.TimestampTrunc)):
        return expression

    input_ = expression.this
    if isinstance(input_, exp.Null):
        # Snowflake returns an untyped NULL unchanged, with TEXT metadata
        return input_

    # the replacement's children aren't visited, so transform any DATE_TRUNC nested in the input
    return exp.Anonymous(
        this="_fs_global.main._fs_date_trunc",
        expressions=[exp.Literal.string(expression.text("unit")), input_.transform(date_trunc_date, copy=False)],
    )


def _trunc_as_written(expression: Expr) -> Expr:
    """Spell a DateTrunc as written, TRUNC(input, unit) or DATE_TRUNC(unit, input), for naming its result.

    sqlglot parses both TRUNC(d, 'month') and DATE_TRUNC('month', <a DATE>) into a DateTrunc. The parser records the
    position of the function name, so its length tells the two apart.
    """
    if not isinstance(expression, exp.DateTrunc):
        return expression
    if _meta_token_len(expression) == len("DATE_TRUNC"):
        return expression
    return exp.Trunc(
        this=expression.this.transform(_trunc_as_written, copy=False),
        decimals=expression.args["unit"],
    )


def dateadd_string_literal_timestamp_cast(expression: Expr) -> Expr:
    """Snowflake's DATEADD function implicitly casts string literals to
    timestamps regardless of unit.
    """
    if not isinstance(expression, exp.DateAdd):
        return expression

    if not isinstance(expression.this, exp.Literal) or not expression.this.is_string:
        return expression

    new_dateadd = expression.copy()
    new_dateadd.set(
        "this",
        exp.Cast(
            this=expression.this,
            # TODO: support TIMESTAMP_TYPE_MAPPING of TIMESTAMP_LTZ/TZ
            to=exp.DataType(this=exp.DataType.Type.TIMESTAMP, nested=False, prefix=False),
        ),
    )

    return new_dateadd


def datediff_string_literal_timestamp_cast(expression: Expr) -> Expr:
    """Snowflake's DATEDIFF function implicitly casts string literals to
    timestamps regardless of unit.
    """

    if not isinstance(expression, exp.DateDiff):
        return expression

    op1 = expression.this.copy()
    op2 = expression.expression.copy()

    if isinstance(op1, exp.Literal) and op1.is_string:
        op1 = exp.Cast(
            this=op1,
            # TODO: support TIMESTAMP_TYPE_MAPPING of TIMESTAMP_LTZ/TZ
            to=exp.DataType(this=exp.DataType.Type.TIMESTAMP, nested=False, prefix=False),
        )

    if isinstance(op2, exp.Literal) and op2.is_string:
        op2 = exp.Cast(
            this=op2,
            # TODO: support TIMESTAMP_TYPE_MAPPING of TIMESTAMP_LTZ/TZ
            to=exp.DataType(this=exp.DataType.Type.TIMESTAMP, nested=False, prefix=False),
        )

    new_datediff = expression.copy()
    new_datediff.set("this", op1)
    new_datediff.set("expression", op2)

    return new_datediff


def extract_comment_on_columns(expression: Expr) -> Expr:
    """Extract column comments, removing it from the Expression.

    duckdb doesn't support comments. So we remove them from the expression and store them in the column_comment arg.
    We also replace the transform the expression to NOP if the statement can't be executed by duckdb.

    Args:
        expression (Expr): the expression that will be transformed.

    Returns:
        Expr: The transformed expression, with any comment stored in the new 'table_comment' arg.
    """

    if isinstance(expression, exp.Alter) and (actions := expression.args.get("actions")):
        new_actions: list[Expr] = []
        col_comments: list[tuple[str, str]] = []
        for a in actions:
            if isinstance(a, exp.AlterColumn) and (comment := a.args.get("comment")):
                col_comments.append((a.name, comment.this))
            else:
                new_actions.append(a)
        if not new_actions:
            expression = SUCCESS_NOP.copy()
        else:
            expression.set("actions", new_actions)
        expression.args["col_comments"] = col_comments

    return expression


def flatten(expression: Expr) -> Expr:
    """Flatten an array or object.

    See https://docs.snowflake.com/en/sql-reference/functions/flatten

    Supports both JSON arrays and JSON objects via the _fs_flatten macro.
    """
    if (isinstance(expression, (exp.Lateral, exp.TableFromRows))) and isinstance(expression.this, exp.Explode):
        input_ = (
            expression.this.this.expression if isinstance(expression.this.this, exp.Kwarg) else expression.this.this
        )
        alias = expression.args.get("alias")
        return exp.Table(this=exp.Anonymous(this="_fs_flatten", expressions=[input_]), alias=alias)

    return expression


def flatten_value_cast_as_varchar(expression: Expr) -> Expr:
    """Return raw unquoted string when flatten VALUE is cast to varchar.

    Returns a raw string using the Duckdb ->> operator, aka the json_extract_string function, see
    https://duckdb.org/docs/extensions/json#json-extraction-functions
    """
    if (
        isinstance(expression, exp.Cast)
        and isinstance(expression.this, exp.Column)
        and expression.this.name.upper() == "VALUE"
        and expression.to.this in [exp.DataType.Type.VARCHAR, exp.DataType.Type.TEXT]
        and (select := expression.find_ancestor(exp.Select))
        and select.find(exp.Explode)
    ):
        return exp.JSONExtractScalar(this=expression.this, expression=exp.JSONPath(expressions=[exp.JSONPathRoot()]))

    return expression


def float_to_double(expression: Expr) -> Expr:
    """Convert float to double for 64 bit precision.

    Snowflake floats are all 64 bit (ie: double)
    see https://docs.snowflake.com/en/sql-reference/data-types-numeric#float-float4-float8
    """

    if isinstance(expression, exp.DataType) and expression.this == exp.DataType.Type.FLOAT:
        expression.args["this"] = exp.DataType.Type.DOUBLE

    return expression


def hex_string(expression: Expr) -> Expr:
    """Convert HexString to from_hex().

    Snowflake X'...' literals are binary values.
    DuckDB from_hex('...') creates binary values.
    """
    if isinstance(expression, exp.HexString):
        return exp.Anonymous(this="from_hex", expressions=[exp.Literal.string(expression.this)])
    return expression


def haversine(expression: Expr) -> Expr:
    """Transform HAVERSINE to the _fs_haversine macro.

    See https://docs.snowflake.com/en/sql-reference/functions/haversine
    """
    if isinstance(expression, exp.Anonymous) and expression.name.upper() == "HAVERSINE":
        return exp.Anonymous(this="_fs_haversine", expressions=expression.expressions)
    return expression


def identifier(expression: Expr, params: MutableParams | None) -> Expr:
    """Convert identifier function to an identifier or table.

    See https://docs.snowflake.com/en/sql-reference/identifier-literal
    """

    if not isinstance(expression, exp.Table):
        return expression

    if (
        isinstance(expression.this, exp.Anonymous)
        and isinstance(expression.this.this, str)
        and expression.this.this.upper() == "IDENTIFIER"
    ):
        arg = expression.this.expressions[0]
    elif isinstance(expression.this, exp.DynamicIdentifier):
        arg = expression.this.this
    else:
        return expression

    # ? is parsed as exp.Placeholder
    if isinstance(arg, exp.Placeholder):
        val = str(pop_qmark_param(params, arg.root(), arg))
    elif isinstance(arg, Expr):
        val = arg.name
    else:
        val = str(arg)

    # If the whole identifier is quoted, treat as a single quoted identifier inside a Table node
    if val.startswith('"') and val.endswith('"'):
        return exp.Table(this=exp.Identifier(this=val[1:-1], quoted=True))

    # Split a dotted identifier string into parts, identifying and stripping quoted segments
    parts = [(p[1:-1], True) if p.startswith('"') and p.endswith('"') else (p, False) for p in val.split(".")]
    if len(parts) == 1:
        return exp.Table(this=exp.Identifier(this=parts[0][0], quoted=parts[0][1]))
    elif len(parts) == 2:
        # db.table
        return exp.Table(
            this=exp.Identifier(this=parts[1][0], quoted=parts[1][1]),
            db=exp.Identifier(this=parts[0][0], quoted=parts[0][1]),
        )
    elif len(parts) == 3:
        # catalog.db.table
        return exp.Table(
            this=exp.Identifier(this=parts[2][0], quoted=parts[2][1]),
            db=exp.Identifier(this=parts[1][0], quoted=parts[1][1]),
            catalog=exp.Identifier(this=parts[0][0], quoted=parts[0][1]),
        )
    else:
        # fallback: treat as a single identifier
        return exp.Table(this=exp.Identifier(this=val, quoted=False))


_SIMPLE_JSON_KEY = re.compile(r"^[A-Za-z0-9_]+$")

# Snowflake string-like types that warrant using JSONExtractScalar (->>)
# to return an unquoted string rather than a JSON-encoded value.
# ::varchar -> VARCHAR, ::string / ::text -> TEXT, ::nvarchar -> NVARCHAR
_STRING_CAST_TYPES = {
    exp.DataType.Type.VARCHAR,
    exp.DataType.Type.TEXT,
    exp.DataType.Type.NVARCHAR,
}


def indices_to_json_extract(expression: Expr) -> Expr:
    """Convert indices on objects and arrays to json_extract or json_extract_string

    Supports Snowflake array indices, see
    https://docs.snowflake.com/en/sql-reference/data-types-semistructured#accessing-elements-of-an-array-by-index-or-by-slice
    and object indices, see
    https://docs.snowflake.com/en/sql-reference/data-types-semistructured#accessing-elements-of-an-object-by-key

    Duckdb uses the -> operator, aka the json_extract function, see
    https://duckdb.org/docs/extensions/json#json-extraction-functions

    This works for Snowflake arrays too because we convert them to JSON in duckdb.
    """
    if (
        isinstance(expression, exp.Bracket)
        and len(expression.expressions) == 1
        and (index := expression.expressions[0])
        and isinstance(index, exp.Literal)
        and index.this
    ):
        if isinstance(expression.parent, exp.Cast) and expression.parent.to.this in _STRING_CAST_TYPES:
            # If the parent is a cast to a string type (::varchar, ::string, ::text, ::nvarchar),
            # use JSONExtractScalar to return an unquoted string value.
            klass = exp.JSONExtractScalar
        else:
            klass = exp.JSONExtract
        if index.is_string:
            key = index.this
            # Simple identifiers use standard JSONPath dot notation ($.key).
            # Keys with special characters (e.g. periods) are passed without the $. prefix so
            # DuckDB treats the value as a direct key lookup, bypassing JSONPath path separation.
            path = f"$.{key}" if _SIMPLE_JSON_KEY.match(key) else key
            return klass(this=expression.this, expression=exp.Literal(this=path, is_string=True))
        else:
            return klass(this=expression.this, expression=exp.Literal(this=f"$[{index.this}]", is_string=True))

    return expression


def information_schema_fs(expression: Expr) -> Expr:
    """Redirects for
    * _FS_COLUMNS view which has character_maximum_length or character_octet_length.
    * _FS_TABLES to access additional metadata columns (eg: comment).
    * _FS_VIEWS to return Snowflake's version instead of duckdb's
    * _FS_SCHEMATA to return Snowflake's columns (eg: LAST_ALTERED) instead of duckdb's
    * _FS_LOAD_HISTORY table which duckdb doesn't have.
    """

    if (
        isinstance(expression, exp.Table)
        and expression.db == "INFORMATION_SCHEMA"
        and expression.name in {"COLUMNS", "TABLES", "VIEWS", "SCHEMATA", "LOAD_HISTORY"}
    ):
        expression.set("this", exp.Identifier(this=f"_FS_{expression.name}", quoted=False))
        expression.set("db", exp.Identifier(this="_FS_INFORMATION_SCHEMA", quoted=False))

    return expression


def information_schema_databases(
    expression: Expr,
    current_schema: str | None = None,
) -> Expr:
    if (
        isinstance(expression, exp.Table)
        and (expression.db == "INFORMATION_SCHEMA" or (current_schema and current_schema == "INFORMATION_SCHEMA"))
        and expression.name == "DATABASES"
    ):
        return exp.Table(
            this=exp.Identifier(this="DATABASES", quoted=False),
            db=exp.Identifier(this="_FS_INFORMATION_SCHEMA", quoted=False),
        )
    return expression


NUMBER_38_0 = [
    exp.DataTypeParam(this=exp.Literal(this="38", is_string=False)),
    exp.DataTypeParam(this=exp.Literal(this="0", is_string=False)),
]


def integer_precision(expression: Expr) -> Expr:
    """Convert integers and number(38,0) to bigint.

    So fetch_all will return int and dataframes will return them with a dtype of int64.
    """
    if (
        isinstance(expression, exp.DataType)
        and expression.this == exp.DataType.Type.DECIMAL
        and (not expression.expressions or expression.expressions == NUMBER_38_0)
    ) or expression.this in (exp.DataType.Type.INT, exp.DataType.Type.SMALLINT, exp.DataType.Type.TINYINT):
        return exp.DataType(
            this=exp.DataType.Type.BIGINT,
            nested=False,
            prefix=False,
        )

    return expression


def json_extract_cased_as_varchar(expression: Expr) -> Expr:
    """Convert json to varchar inside JSONExtract.

    Snowflake case conversion (upper/lower) turns variant into varchar. This
    mimics that behaviour within get_path.

    TODO: a generic version that works on any variant, not just JSONExtract

    Returns a raw string using the Duckdb ->> operator, aka the json_extract_string function, see
    https://duckdb.org/docs/extensions/json#json-extraction-functions
    """
    if (
        isinstance(expression, (exp.Upper, exp.Lower))
        and (gp := expression.this)
        and isinstance(gp, exp.JSONExtract)
        and (path := gp.expression)
        and isinstance(path, exp.JSONPath)
    ):
        expression.set("this", exp.JSONExtractScalar(this=gp.this, expression=path))

    return expression


def json_extract_cast_as_varchar(expression: Expr) -> Expr:
    """Return raw unquoted string when casting json extraction to varchar.

    Returns a raw string using the Duckdb ->> operator, aka the json_extract_string function, see
    https://duckdb.org/docs/extensions/json#json-extraction-functions
    """
    if (
        isinstance(expression, exp.Cast)
        and (je := expression.this)
        and isinstance(je, exp.JSONExtract)
        and (path := je.expression)
        and isinstance(path, exp.JSONPath)
    ):
        je.replace(exp.JSONExtractScalar(this=je.this, expression=path))
    return expression


def json_extract_precedence(expression: Expr) -> Expr:
    """Associate json extract operands to avoid duckdb operators of higher precedence transforming the expression.

    See https://github.com/tekumara/fakesnow/issues/53
    """
    if isinstance(expression, (exp.JSONExtract, exp.JSONExtractScalar)):
        return exp.Paren(this=expression)
    return expression


def random(expression: Expr) -> Expr:
    """Convert random() and random(seed).

    Snowflake random() is an signed 64 bit integer.
    Duckdb random() is a double between 0 and 1 and uses setseed() to set the seed.
    """
    if isinstance(expression, exp.Select) and (rand := expression.find(exp.Rand)):
        # shift result to between min and max signed 64bit integer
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

        # convert seed to double between 0 and 1 by dividing by max INTEGER (int32)
        # (not max BIGINT (int64) because we don't have enough floating point precision to distinguish seeds)
        # then attach to SELECT as the seed arg
        # (we can't attach it to exp.Rand because it will be rendered in the sql)
        if rand.this and isinstance(rand.this, exp.Literal):
            expression.args["seed"] = f"{rand.this}/2147483647-0.5"

    return expression


def sample(expression: Expr) -> Expr:
    if isinstance(expression, exp.TableSample) and not expression.args.get("method"):
        # set snowflake default (bernoulli) rather than use the duckdb default (system)
        # because bernoulli works better at small row sizes like we have in tests
        expression.set("method", exp.Var(this="BERNOULLI"))

    return expression


# A star can carry a column filter, eg: * ILIKE 'col1%', which isn't supported yet.
_STAR_FILTERS = ("ilike", "except_", "replace", "rename")


def _star_arg(expression: Expr) -> Expr | None:
    """Return the star argument of OBJECT_CONSTRUCT, if it's one that can be transformed."""

    if not expression.is_star:
        return None

    star = expression.this if isinstance(expression, exp.Column) else expression
    if any(star.args.get(name) for name in _STAR_FILTERS):
        return None

    return expression


def _star_object(star: Expr, *, keep_nulls: bool) -> Expr:
    """Build an object containing every column the star refers to."""

    table = star.args.get("table") if isinstance(star, exp.Column) else None
    if table is not None:
        # a qualified star, eg: t.*, names a single source which TO_JSON accepts directly
        source = exp.Column(this=table.copy())
    else:
        # an unqualified star is every column in scope, ie: whatever COLUMNS(*) expands to,
        # spread into STRUCT_PACK args so the column names don't need to be known here
        source = exp.Anonymous(this="STRUCT_PACK", expressions=[exp.var("*COLUMNS(*)")])

    if keep_nulls:
        return exp.Anonymous(this="TO_JSON", expressions=[source])

    return exp.Anonymous(this="_FS_OBJECT_CONSTRUCT_STAR", expressions=[source])


def object_construct(expression: Expr) -> Expr:
    """Convert OBJECT_CONSTRUCT/OBJECT_CONSTRUCT_KEEP_NULL to _FS_OBJECT_CONSTRUCT.

    A star argument, eg: OBJECT_CONSTRUCT(*), becomes TO_JSON instead, because
    _FS_OBJECT_CONSTRUCT needs the keys and values which a star doesn't provide.
    """

    items: list[tuple[Expr, Expr]] = []

    if isinstance(expression, exp.StarMap):
        # OBJECT_CONSTRUCT(*) or OBJECT_CONSTRUCT(t.*)
        star = _star_arg(expression.this)
        return _star_object(star, keep_nulls=False) if star else expression

    elif isinstance(expression, exp.Struct):
        # OBJECT_CONSTRUCT
        keep_nulls = False

        for prop in expression.expressions:
            assert isinstance(prop, exp.PropertyEQ)
            items.append((prop.left.copy(), prop.right.copy()))

    elif isinstance(expression, exp.JSONObject):
        # OBJECT_CONSTRUCT_KEEP_NULL
        keep_nulls = True

        # OBJECT_CONSTRUCT_KEEP_NULL(*) is a single star rather than key/value pairs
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

        # convert values to JSON, because lists need to have elements of the same type
        values.append(exp.Anonymous(this="TO_JSON", expressions=[value]))

    return exp.Anonymous(
        this="_FS_OBJECT_CONSTRUCT",
        expressions=[
            exp.Array(expressions=keys),
            exp.Array(expressions=values),
            exp.true() if keep_nulls else exp.false(),
        ],
    )


def regex_replace(expression: Expr) -> Expr:
    """Transform regex_replace expressions from snowflake to duckdb."""

    if isinstance(expression, exp.RegexpReplace) and isinstance(expression.expression, exp.Literal):
        if len(expression.args) > 3:
            # see https://docs.snowflake.com/en/sql-reference/functions/regexp_replace
            raise NotImplementedError(
                "REGEXP_REPLACE with additional parameters (eg: <position>, <occurrence>, <parameters>)"
            )

        # pattern: snowflake requires escaping backslashes in single-quoted string constants, but duckdb doesn't
        # see https://docs.snowflake.com/en/sql-reference/functions-regexp#label-regexp-escape-character-caveats
        expression.set("expression", exp.Literal(this=expression.expression.this.replace("\\\\", "\\"), is_string=True))

        if not expression.args.get("replacement"):
            # if no replacement string, the snowflake default is ''
            expression.set("replacement", exp.Literal(this="", is_string=True))

        # snowflake regex replacements are global
        expression.set("modifiers", exp.Literal(this="g", is_string=True))

    return expression


def regex_substr(expression: Expr) -> Expr:
    """Transform regex_substr expressions from snowflake to duckdb.

    See https://docs.snowflake.com/en/sql-reference/functions/regexp_substr
    """

    if isinstance(expression, exp.RegexpExtract):
        subject = expression.this

        # pattern: snowflake requires escaping backslashes in single-quoted string constants, but duckdb doesn't
        # see https://docs.snowflake.com/en/sql-reference/functions-regexp#label-regexp-escape-character-caveats
        pattern = expression.expression
        pattern.args["this"] = pattern.this.replace("\\\\", "\\")

        # number of characters from the beginning of the string where the function starts searching for matches
        position = expression.args["position"] or exp.Literal(this="1", is_string=False)

        # which occurrence of the pattern to match
        occurrence = expression.args["occurrence"]
        occurrence = int(occurrence.this) if occurrence else 1

        # the duckdb dialect increments bracket (ie: index) expressions by 1 because duckdb is 1-indexed,
        # so we need to compensate by subtracting 1
        occurrence = exp.Literal(this=str(occurrence - 1), is_string=False)

        has_e_param = False
        if parameters := expression.args["parameters"]:
            # Check for 'e' parameter BEFORE removing it
            if isinstance(parameters.this, str) and "e" in parameters.this:
                has_e_param = True
            # 'e' parameter doesn't make sense for duckdb
            regex_parameters = exp.Literal(this=parameters.this.replace("e", ""), is_string=True)
        else:
            regex_parameters = exp.Literal(is_string=True)

        # sqlglot defaults group to 0 if missing.
        group_num = expression.args.get("group")
        assert group_num

        # If 'e' is present, and group num is not, then default to 1 (the first group)
        # see https://docs.snowflake.com/en/sql-reference/functions/regexp_substr#:~:text=then%20the%20group_num-,defaults%20to%201,-(the%20first%20group
        if isinstance(group_num, exp.Literal) and group_num.this == "0" and has_e_param:
            group_num = exp.Literal(this="1", is_string=False)

        expression = exp.Bracket(
            this=exp.Anonymous(
                this="regexp_extract_all",
                expressions=[
                    # slice subject from position onwards
                    exp.Bracket(this=subject, expressions=[exp.Slice(this=position)]),
                    pattern,
                    group_num,
                    regex_parameters,
                ],
            ),
            # select index of occurrence
            expressions=[occurrence],
        )

    return expression


# TODO: move this into a Dialect as a transpilation
def set_schema(expression: Expr, current_database: str | None) -> Expr:
    """Transform USE SCHEMA/DATABASE to SET schema.

    Example:
        >>> import sqlglot
        >>> sqlglot.parse_one("USE SCHEMA bar").transform(set_schema, current_database="foo").sql()
        "SET schema = 'foo.bar'"
        >>> sqlglot.parse_one("USE SCHEMA foo.bar").transform(set_schema).sql()
        "SET schema = 'foo.bar'"
        >>> sqlglot.parse_one("USE DATABASE marts").transform(set_schema).sql()
        "SET schema = 'marts.main'"
        >>> sqlglot.parse_one("USE ROLE analyst").transform(set_schema).sql()
        "SELECT 'Statement executed successfully.' AS status"

        See tests for more examples.
    Args:
        expression (Expr): the expression that will be transformed.

    Returns:
        Expr: A SET schema expression if the input is a USE
            expression, otherwise expression is returned as-is.
    """

    if (
        isinstance(expression, exp.Use)
        and (kind := expression.args.get("kind"))
        and isinstance(kind, exp.Var)
        and kind.name
    ):
        if kind.name.upper() not in ["SCHEMA", "DATABASE"]:
            # duckdb has no roles or warehouses, so USE ROLE/WAREHOUSE is a NOP
            return SUCCESS_NOP

        assert expression.this, f"No identifier for USE expression {expression}"

        if kind.name.upper() == "DATABASE":
            # duckdb's default schema is main
            database = expression.this.name
            return exp.Command(
                this="SET", expression=exp.Literal.string(f"schema = '{database}.main'"), set_database=database
            )
        else:
            # SCHEMA
            if db := expression.this.args.get("db"):
                db_name = db.name
                set_database = db_name
            else:
                # isn't qualified with a database
                db_name = current_database
                set_database = None

            # assertion always true because check_db_schema is called before this
            assert db_name

            schema = expression.this.name
            if schema == "MAIN":
                # DuckDB creates an internal lowercase 'main' schema in every database, which fakesnow
                # hides from INFORMATION_SCHEMA/SHOW SCHEMAS; reject unquoted USE SCHEMA main rather
                # than silently binding to it. Quoted "main" is PUA-encoded and unaffected.
                raise snowflake.connector.errors.ProgrammingError(
                    msg="SQL compilation error:\nObject does not exist, or operation cannot be performed.",
                    errno=2043,
                    sqlstate="02000",
                )
            return exp.Command(
                this="SET",
                expression=exp.Literal.string(f"schema = '{db_name}.{schema}'"),
                set_database=set_database,
                set_schema=schema,
            )

    return expression


def split(expression: Expr) -> Expr:
    """
    Convert output of duckdb str_split from varchar[] to JSON array to match Snowflake.
    """
    if isinstance(expression, exp.Split):
        return exp.Anonymous(this="to_json", expressions=[expression])

    return expression


def tag(expression: Expr) -> Expr:
    """Handle tags. Transfer tags into upserts of the tag table.

    duckdb doesn't support tags. In lieu of a full implementation, for now we make it a NOP.

    Example:
        >>> import sqlglot
        >>> sqlglot.parse_one("ALTER TABLE table1 SET TAG foo='bar'").transform(tag).sql()
        "SELECT 'Statement executed successfully.'"
    Args:
        expression (Expr): the expression that will be transformed.

    Returns:
        Expr: The transformed expression.
    """

    if isinstance(expression, exp.Alter) and (actions := expression.args.get("actions")):
        for a in actions:
            if isinstance(a, exp.AlterSet) and a.args.get("tag"):
                return SUCCESS_NOP
    elif (
        isinstance(expression, exp.Command)
        and (cexp := expression.args.get("expression"))
        and isinstance(cexp, str)
        and "SET TAG" in cexp.upper()
    ):
        # alter table modify column set tag
        return SUCCESS_NOP
    elif (
        isinstance(expression, (exp.Create, exp.Drop))
        and (kind := expression.args.get("kind"))
        and isinstance(kind, str)
        and kind.upper() == "TAG"
    ):
        return SUCCESS_NOP

    return expression


def to_date(expression: Expr) -> Expr:
    """Convert to_date() to a cast.

    See https://docs.snowflake.com/en/sql-reference/functions/to_date

    Example:
        >>> import sqlglot
        >>> sqlglot.parse_one("SELECT to_date(to_timestamp(0))").transform(to_date).sql()
        "SELECT CAST(DATE_TRUNC('day', TO_TIMESTAMP(0)) AS DATE)"
    Args:
        expression (Expr): the expression that will be transformed.

    Returns:
        Expr: The transformed expression.
    """

    if isinstance(expression, exp.Anonymous) and expression.name.upper() == "TO_DATE":
        return exp.Cast(
            this=expression.expressions[0],
            to=exp.DataType(this=exp.DataType.Type.DATE, nested=False, prefix=False),
        )
    return expression


def _get_to_number_args(e: exp.ToNumber) -> tuple[Expr | None, Expr | None, Expr | None]:
    arg_format = e.args.get("format")
    arg_precision = e.args.get("precision")
    arg_scale = e.args.get("scale")

    _format = None
    _precision = None
    _scale = None

    # to_number(value, <format>, <precision>, <scale>)
    if arg_format:
        if arg_format.is_string:
            # to_number('100', 'TM9' ...)
            _format = arg_format

            # to_number('100', 'TM9', 10 ...)
            if arg_precision:
                _precision = arg_precision

                # to_number('100', 'TM9', 10, 2)
                if arg_scale:
                    _scale = arg_scale
        else:
            # to_number('100', 10, ...)
            # arg_format is not a string, so it must be precision.
            _precision = arg_format

            # to_number('100', 10, 2)
            # And arg_precision must be scale
            if arg_precision:
                _scale = arg_precision
    elif arg_precision:
        _precision = arg_precision
        if arg_scale:
            _scale = arg_scale

    return _format, _precision, _scale


def to_decimal(expression: Expr) -> Expr:
    """Transform to_decimal, to_number, to_numeric, try_to_decimal, try_to_number, try_to_numeric
    expressions from snowflake to duckdb.

    See https://docs.snowflake.com/en/sql-reference/functions/to_decimal
    and https://docs.snowflake.com/en/sql-reference/functions/try_to_decimal
    """

    if isinstance(expression, exp.ToNumber):
        format_, precision, scale = _get_to_number_args(expression)
        if format_:
            raise NotImplementedError(f"{expression.this} with format argument")

        if not precision:
            precision = exp.Literal(this="38", is_string=False)
        if not scale:
            scale = exp.Literal(this="0", is_string=False)

        # Use TryCast for try_to_* functions (safe=True), Cast for regular to_* functions
        is_safe = expression.args.get("safe")
        cast_class = exp.TryCast if is_safe else exp.Cast

        return cast_class(
            this=expression.this,
            to=exp.DataType(this=exp.DataType.Type.DECIMAL, expressions=[precision, scale], nested=False, prefix=False),
        )

    return expression


def to_timestamp(expression: Expr) -> Expr:
    """Transform to_timestamp, to_timestamp_ntz and casts to _fs_to_timestamp function.

    See https://docs.snowflake.com/en/sql-reference/functions/to_timestamp
    """
    default_scale = exp.Literal(this="0", is_string=False)
    # to_timestamp used with a Literal
    if isinstance(expression, exp.UnixToTime):
        return exp.Anonymous(
            this="_fs_to_timestamp", expressions=[expression.this, expression.args.get("scale") or default_scale]
        )
    # to_timestamp used with a Column
    elif isinstance(expression, exp.Anonymous) and expression.name.upper() in ["TO_TIMESTAMP", "TO_TIMESTAMP_NTZ"]:
        return exp.Anonymous(this="_fs_to_timestamp", expressions=[*expression.expressions, default_scale])
    # casting to timestamp or timestamp_ntz
    elif isinstance(expression, exp.Cast) and expression.to.this in (
        exp.DataType.Type.TIMESTAMP,
        exp.DataType.Type.TIMESTAMPNTZ,
    ):
        return exp.Anonymous(this="_fs_to_timestamp", expressions=[expression.this, default_scale])

    return expression


# a utc offset in a strftime format, as sqlglot maps Snowflake's TZH:TZM (%:z) and TZHTZM (%z)
STRFTIME_OFFSET = re.compile(r"(%:z|%z)")


def to_char_tz_offset(expression: Expr) -> Expr:
    """Format the target zone's utc offset when formatting the result of CONVERT_TIMEZONE(<target_tz>, <ts>).

    Snowflake returns a TIMESTAMP_TZ in the target zone, so TZH:TZM and TZHTZM give that zone's offset at the
    instant. duckdb gives a naive timestamp, which formats as +00. So the offset is computed by _fs_tz_offset
    and concatenated with the rest of the format:

        SELECT TO_VARCHAR(CONVERT_TIMEZONE('America/New_York', ts), 'HH24:MI TZH:TZM')
    becomes
        SELECT STRFTIME(CAST(ts AS TIMESTAMPTZ) AT TIME ZONE 'America/New_York', '%H:%M ')
            || _FS_TZ_OFFSET(CAST(ts AS TIMESTAMPTZ), 'America/New_York', ':')

    The cast to TIMESTAMPTZ reads a TIMESTAMP_NTZ in the session time zone (UTC), as Snowflake does.
    The three-argument form returns a TIMESTAMP_NTZ and is left unchanged.
    """
    if not (
        isinstance(expression, exp.TimeToStr)
        and isinstance(convert := expression.this, exp.ConvertTimezone)
        and not convert.args.get("source_tz")
        and isinstance(fmt := expression.args.get("format"), exp.Literal)
        and fmt.is_string
    ):
        return expression

    chunks = STRFTIME_OFFSET.split(fmt.this)
    if len(chunks) == 1:
        return expression

    target_tz = convert.args["target_tz"]
    ts = exp.cast(convert.args["timestamp"], exp.DataType.Type.TIMESTAMPTZ)
    local = exp.ConvertTimezone(target_tz=target_tz.copy(), timestamp=ts.copy())

    parts: list[Expr] = [
        exp.Anonymous(
            this="_fs_tz_offset",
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


def to_variant(expression: Expr) -> Expr:
    """Convert to_variant to to_json.

    See https://docs.snowflake.com/en/sql-reference/functions/to_variant
    """

    if isinstance(expression, exp.ToVariant):
        return exp.Anonymous(this="TO_JSON", expressions=[expression.this.copy()])

    return expression


def timestamp_ntz(expression: Expr) -> Expr:
    """Convert timestamp_ntz (snowflake) to timestamp (duckdb).

    NB: timestamp_ntz defaults to nanosecond precision (ie: NTZ(9)). The duckdb equivalent is TIMESTAMP_NS.
    However we use TIMESTAMP (ie: microsecond precision) here rather than TIMESTAMP_NS to avoid
    https://github.com/duckdb/duckdb/issues/7980 in test_write_pandas_timestamp_ntz.
    """

    if isinstance(expression, exp.DataType) and expression.this == exp.DataType.Type.TIMESTAMPNTZ:
        return exp.DataType(this=exp.DataType.Type.TIMESTAMP)

    return expression


def trim_cast_varchar(expression: Expr) -> Expr:
    """Snowflake's TRIM casts input to VARCHAR implicitly."""

    if not (isinstance(expression, exp.Trim)):
        return expression

    operand = expression.this
    if isinstance(operand, exp.Cast) and operand.to.this in [exp.DataType.Type.VARCHAR, exp.DataType.Type.TEXT]:
        return expression

    return exp.Trim(
        this=exp.Cast(this=operand, to=exp.DataType(this=exp.DataType.Type.VARCHAR, nested=False, prefix=False))
    )


def try_parse_json(expression: Expr) -> Expr:
    """Convert TRY_PARSE_JSON() to TRY_CAST(... as JSON).

    Example:
        >>> import sqlglot
        >>> sqlglot.parse_one("select try_parse_json('{}')").transform(parse_json).sql()
        "SELECT TRY_CAST('{}' AS JSON)"
    Args:
        expression (Expr): the expression that will be transformed.

    Returns:
        Expr: The transformed expression.
    """

    if isinstance(expression, exp.Anonymous) and expression.name.upper() == "TRY_PARSE_JSON":
        expressions = expression.expressions
        return exp.TryCast(
            this=expressions[0],
            to=exp.DataType(this=exp.DataType.Type.JSON, nested=False),
        )

    return expression


def semi_structured_types(expression: Expr) -> Expr:
    """Convert OBJECT, ARRAY, and VARIANT types to duckdb compatible types.

    Structured types, eg: ARRAY(VARCHAR) or OBJECT(a INT NOT NULL), become JSON
    too. Their element types and field constraints aren't carried over, because
    duckdb would read them as a type modifier and reject them, ie: JSON(TEXT).

    Example:
        >>> import sqlglot
        >>> sqlglot.parse_one("CREATE TABLE table1 (name object)").transform(semi_structured_types).sql()
        "CREATE TABLE table1 (name JSON)"
    Args:
        expression (Expr): the expression that will be transformed.

    Returns:
        Expr: The transformed expression.
    """

    if isinstance(expression, exp.DataType) and expression.this in [
        exp.DataType.Type.ARRAY,
        exp.DataType.Type.OBJECT,
        exp.DataType.Type.VARIANT,
    ]:
        return exp.DataType(this=exp.DataType.Type.JSON, nested=False)

    return expression


def upper_case_unquoted_identifiers(expression: Expr) -> Expr:
    """Upper case unquoted identifiers and encode lowercase letters in quoted identifiers.

    Snowflake resolves unquoted identifiers as upper case and quoted identifiers case-sensitively,
    while DuckDB resolves all identifiers case-insensitively on ASCII a-z. Uppercasing unquoted
    identifiers and mapping ASCII lowercase in quoted identifiers to Plane-16 PUA preserves
    Snowflake's case-sensitive matching inside DuckDB's own binder.

    Example:
        >>> import sqlglot
        >>> sqlglot.parse_one("select name, name as fname from table1").transform(upper_case_unquoted_identifiers).sql()
        'SELECT NAME, NAME AS FNAME FROM TABLE1'
    Args:
        expression (Expr): the expression that will be transformed.

    Returns:
        Expr: The transformed expression.
    """

    if isinstance(expression, exp.Identifier) and isinstance(expression.this, str):
        if not expression.quoted:
            new = expression.copy()
            new.set("this", expression.this.upper())
            return new
        encoded = encode_ident(expression.this)
        if encoded != expression.this:
            new = expression.copy()
            new.set("this", encoded)
            return new

    return expression


def values_columns(expression: Expr) -> Expr:
    """Support column1, column2 expressions in VALUES.

    Snowflake uses column1, column2 .. for unnamed columns in VALUES. Whereas duckdb uses col0, col1 ..
    See https://docs.snowflake.com/en/sql-reference/constructs/values#examples
    """

    if (
        isinstance(expression, exp.Values)
        and not expression.alias
        and expression.find_ancestor(exp.Select)
        and (values := expression.find(exp.Tuple))
    ):
        num_columns = len(values.expressions)
        columns = [exp.Identifier(this=f"COLUMN{i + 1}", quoted=True) for i in range(num_columns)]
        expression.set("alias", exp.TableAlias(this=exp.Identifier(this="_", quoted=False), columns=columns))

    return expression


def create_table_as(expression: Expr, duck_conn: DuckDBPyConnection) -> Expr:
    if (
        isinstance(expression, exp.Create)
        and expression.kind == "TABLE"
        and isinstance(expression.expression, (exp.Select, exp.Subquery))
        and isinstance(expression.this, exp.Schema)
        and len(expression.this.expressions) > 0
    ):
        # Extract the column definitions from the schema
        schema = expression.this
        create_col_defs: list[exp.ColumnDef] = schema.expressions

        if isinstance(expression.expression, exp.Subquery):
            select_query = expression.expression.unnest()
        else:
            select_query = expression.expression

        if any(isinstance(expr, exp.Star) for expr in select_query.expressions):
            # convert SELECT * to SELECT <col1>, <col2>, ...
            duck_conn.execute(f"DESCRIBE {select_query}")
            select_query.set(
                "expressions",
                [exp.Column(this=exp.Identifier(this=col[0], quoted=True)) for col in duck_conn.fetchall()],
            )

        if len(select_query.expressions) != len(create_col_defs):
            raise snowflake.connector.errors.ProgrammingError(
                msg="SQL compilation error:\nInvalid column definition list", errno=2026, sqlstate="42601"
            )

        # Transform the SELECT to add casting and aliasing based on the schema
        new_expressions = []
        for i, col_def in enumerate(create_col_defs):
            create_col_id = col_def.this
            assert isinstance(create_col_id, exp.Identifier), f"Expected Identifier, got {type(create_col_id)}"
            create_col_type = col_def.kind
            select_col = select_query.expressions[i]

            inner = select_col.this if isinstance(select_col, exp.Alias) else select_col
            cast_expr = exp.Cast(this=inner, to=create_col_type)
            aliased_expr = exp.Alias(this=cast_expr, alias=create_col_id)

            new_expressions.append(aliased_expr)

        select_query.set("expressions", new_expressions)

        # Remove the schema from the CREATE statement - just keep the table identifier
        expression.set("this", schema.this)

    return expression


def create_user(expression: Expr) -> Expr:
    """Transform CREATE USER to a query against the global database's information_schema._fs_users table.

    https://docs.snowflake.com/en/sql-reference/sql/create-user
    """
    # XXX: this is a placeholder. We need to implement the full CREATE USER syntax, but
    #      sqlglot doesnt yet support Create for snowflake.
    if isinstance(expression, exp.Command) and expression.this == "CREATE":
        sub_exp = expression.expression.strip()
        if sub_exp.upper().startswith("USER"):
            _, name, *ignored = sub_exp.split(" ")
            if ignored:
                raise NotImplementedError(f"`CREATE USER` with {ignored}")
            return sqlglot.parse_one(
                f"INSERT INTO _fs_global._fs_information_schema._fs_users (name) VALUES ('{name}')", read="duckdb"
            )

    return expression


def alter_session(expression: Expr) -> Expr:
    """Handle ALTER SESSION.

    Supported parameters:
    - QUOTED_IDENTIFIERS_IGNORE_CASE:
        - SET ... = false      => NOP success
        - UNSET ...            => NOP success
        - SET ... = true       => Not implemented
    - AUTOCOMMIT:
        - SET ... = true/false => success (returns NOP success with side effect arg)
    """

    if (
        isinstance(expression, exp.Alter)
        and expression.kind == "SESSION"
        and (alter_session := expression.find(exp.AlterSession))
    ):
        items = alter_session.args.get("expressions") or []

        if items and isinstance(items[0], exp.SetItem):
            action = items[0].this
            name_expr = action.this if isinstance(action, exp.EQ) else action
            rhs = action.expression if isinstance(action, exp.EQ) else None
            if isinstance(name_expr, (exp.Identifier, exp.Var)):
                name = name_expr.name.upper()

                if name == "QUOTED_IDENTIFIERS_IGNORE_CASE" and (
                    bool(alter_session.args.get("unset")) or (isinstance(rhs, exp.Boolean) and rhs.this is False)
                ):
                    return SUCCESS_NOP

                elif name == "AUTOCOMMIT" and isinstance(rhs, exp.Boolean):
                    new = SUCCESS_NOP.copy()
                    new.args["set_autocommit"] = rhs.this
                    return new

        raise NotImplementedError(expression.sql(dialect="snowflake"))

    return expression


def update_variables(
    expression: Expr,
    variables: Variables,
) -> Expr:
    if Variables.is_variable_modifier(expression):
        variables.update_variables(expression)
        return SUCCESS_NOP  # Nothing further to do if its a SET/UNSET operation.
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
    """Convert sha2() or sha2_hex() to sha256().

    Convert sha2_binary() to unhex(sha256()).

    Example:
        >>> import sqlglot
        >>> sqlglot.parse_one("insert into table1 (name) select sha2('foo')").transform(sha256).sql()
        "INSERT INTO table1 (name) SELECT SHA256('foo')"
    Args:
        expression (Expr): the expression that will be transformed.

    Returns:
        Expr: The transformed expression.
    """

    if isinstance(expression, exp.SHA2):
        return _rewrite_sha_call(expression.this, expression.args.get("length"), "SHA2")

    elif isinstance(expression, exp.SHA2Digest):
        return _rewrite_sha_call(expression.this, expression.args.get("length"), "SHA2_BINARY", binary=True)

    elif isinstance(expression, exp.Anonymous) and expression.this.upper() == "SHA2_HEX":
        return _rewrite_anonymous_sha(expression, "SHA2_HEX")

    elif isinstance(expression, exp.Anonymous) and expression.this.upper() == "SHA2_BINARY":
        return _rewrite_anonymous_sha(expression, "SHA2_BINARY", binary=True)

    return expression


def result_scan(expression: Expr) -> Expr:
    """
    Transform SELECT * FROM TABLE(RESULT_SCAN('sfqid')) to mark it for special handling.

    This allows the cursor to fetch results from the results cache instead of executing
    the query against DuckDB.
    """
    if (
        isinstance(expression, exp.Select)
        and (from_ := expression.args.get("from_"))
        and isinstance(from_.this, exp.TableFromRows)
        and isinstance(from_.this.this, exp.Anonymous)
        and from_.this.this.name.upper() == "RESULT_SCAN"
        and from_.this.this.expressions
        and isinstance(from_.this.this.expressions[0], exp.Literal)
    ):
        sfqid = from_.this.this.expressions[0].this
        # Attach the sfqid to the expression for the cursor to handle
        expression.args["result_scan_sfqid"] = sfqid
    return expression


def sequence_nextval(expression: Expr) -> Expr:
    """Transform Snowflake sequence nextval syntax to DuckDB syntax.

    Converts "sequence_name.nextval" to "nextval('sequence_name')".

    Example:
        >>> import sqlglot
        >>> sqlglot.parse_one("SELECT seq_01.nextval").transform(sequence_nextval).sql()
        "SELECT NEXTVAL('seq_01') AS NEXTVAL"
    """
    # Check if this is a Column with nextval
    if (
        isinstance(expression, exp.Column)
        and isinstance(expression.this, exp.Identifier)
        and expression.this.this.upper() == "NEXTVAL"
        and expression.table
    ):
        table_name = expression.table
        nextval = exp.Anonymous(this="nextval", expressions=[exp.Literal(this=table_name, is_string=True)])

        # Already aliased
        if isinstance(expression.parent, exp.Alias):
            return nextval

        # Non-aliased case: seq_01.nextval -> nextval('seq_01') AS NEXTVAL
        return exp.Alias(
            this=nextval,
            alias=exp.Identifier(this="NEXTVAL", quoted=False),
        )

    return expression


# Numeric-only aggregate functions that fail on VARCHAR in DuckDB.
# Snowflake implicitly casts VARCHAR to numeric for these.
_NUMERIC_ONLY_AGGS = (
    exp.Sum,
    exp.Avg,
    exp.Variance,
    exp.Stddev,
    exp.StddevSamp,
    exp.StddevPop,
    exp.VariancePop,
    exp.Median,
)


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
        function_name = "STDDEV_SAMP" if _meta_token_len(expression) == len("STDDEV_SAMP") else "STDDEV"
    elif isinstance(expression, exp.VariancePop):
        function_name = "VARIANCE_POP"
    elif isinstance(expression, exp.Median):
        function_name = "MEDIAN"

    if function_name is None:
        return None

    return f"{function_name}({arg.sql(dialect='snowflake').upper()})"


def numeric_agg_implicit_cast(expression: Expr) -> Expr:
    """Wrap arguments to numeric aggregate functions with TRY_CAST(... AS DOUBLE).

    Snowflake implicitly casts VARCHAR to numeric when used in aggregate functions
    like SUM(), AVG(), MEDIAN(), etc. DuckDB is strict and rejects these. This
    transform adds an explicit TRY_CAST to match Snowflake's behavior while
    preserving Snowflake-style column names for rewritten select projections.

    Only applies when the argument is not already a Cast/TryCast expression.

    Example:
        >>> import sqlglot
        >>> sqlglot.parse_one("SELECT SUM(amount) FROM t").transform(numeric_agg_implicit_cast).sql()
        'SELECT SUM(TRY_CAST(amount AS DOUBLE)) AS "SUM(AMOUNT)" FROM t'
    """
    if isinstance(expression, _NUMERIC_ONLY_AGGS):
        arg = expression.this
        col_name = None if isinstance(expression.parent, exp.Alias) else _numeric_agg_col_name(expression, arg)
        # Don't double-cast if already cast
        if not isinstance(arg, (exp.Cast, exp.TryCast)):
            expression.set(
                "this",
                exp.TryCast(this=arg, to=exp.DataType(this=exp.DataType.Type.DOUBLE)),
            )
        if col_name and isinstance(expression.parent, exp.Select):
            return exp.alias_(expression, col_name, quoted=True)
    return expression


# a numeric utc offset at the end of a timestamp literal, ie: " +09:00", " -0700", " Z"
TIMESTAMP_OFFSET = re.compile(r"(\d)\s+([+-]\d{2}:?(?:\d{2})?|Z)$")

TIMESTAMP_WITH_OFFSET_TYPES = (
    exp.DataType.Type.TIMESTAMPTZ,
    exp.DataType.Type.TIMESTAMPLTZ,
)


def timestamp_offsets(expression: Expr) -> Expr:
    """Remove the space before a numeric utc offset in a timestamp literal.

    Snowflake accepts a space, duckdb doesn't and reads the offset as a time zone name:

        "2026-01-01 10:00:00 +09:00" -> Unknown TimeZone '+09:00'

    so it's dropped before duckdb sees it.

        SELECT '2026-01-01 10:00:00 +09:00'::TIMESTAMP_TZ
    becomes
        SELECT '2026-01-01 10:00:00+09:00'::TIMESTAMPTZ
    """
    if (
        isinstance(expression, exp.Cast)
        and expression.to.this in TIMESTAMP_WITH_OFFSET_TYPES
        and isinstance(expression.this, exp.Literal)
        and expression.this.is_string
    ):
        literal = expression.this
        collapsed = TIMESTAMP_OFFSET.sub(r"\1\2", literal.this)
        if collapsed != literal.this:
            literal.set("this", collapsed)

    return expression


def insert_overwrite(expression: Expr) -> list[Expr]:
    """Transform INSERT OVERWRITE, which duckdb lacks, into a DELETE of the existing rows and a plain INSERT.

    Snowflake truncates the table within the current transaction, see
    https://docs.snowflake.com/en/sql-reference/sql/insert#optional-parameters
    A DELETE rather than a TRUNCATE keeps the removal in the same implicit transaction as the INSERT.
    """
    if not (isinstance(expression, exp.Insert) and expression.args.get("overwrite")):
        return [expression]

    target = expression.this
    table = target.this if isinstance(target, exp.Schema) else target
    insert = expression.copy()
    insert.set("overwrite", None)
    return [exp.Delete(this=table.copy()), insert]
