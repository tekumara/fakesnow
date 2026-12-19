"""Identifier normalization, INFORMATION_SCHEMA redirection, and Snowflake->DuckDB type lowering."""

from __future__ import annotations

import sqlglot
from sqlglot import Expr, exp

from fakesnow.backend import encode_ident, sql_decode
from fakesnow.types import SERVER_VERSION

_NUMBER_38_0 = [
    exp.DataTypeParam(this=exp.Literal(this="38", is_string=False)),
    exp.DataTypeParam(this=exp.Literal(this="0", is_string=False)),
]

_SEMI_STRUCTURED_TYPES = frozenset(
    {
        exp.DataType.Type.ARRAY,
        exp.DataType.Type.OBJECT,
        exp.DataType.Type.VARIANT,
    }
)

_INTEGER_TYPES = frozenset(
    {
        exp.DataType.Type.INT,
        exp.DataType.Type.SMALLINT,
        exp.DataType.Type.TINYINT,
    }
)

_INFO_SCHEMA_VIEWS = frozenset({"COLUMNS", "TABLES", "VIEWS", "SCHEMATA", "LOAD_HISTORY", "DATABASES"})


def upper_case_unquoted_identifiers(expression: Expr) -> Expr:
    """Upper-case unquoted identifiers and PUA-encode lowercase letters in quoted identifiers.

    Snowflake resolves unquoted identifiers as upper case and quoted identifiers case-sensitively,
    while DuckDB resolves all identifiers case-insensitively on ASCII a-z.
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


def information_schema_fs(expression: Expr, current_schema: str | None = None) -> Expr:
    """Redirect Snowflake INFORMATION_SCHEMA views to _FS_INFORMATION_SCHEMA._FS_* views."""
    if (
        isinstance(expression, exp.Table)
        and (expression.db == "INFORMATION_SCHEMA" or (not expression.db and current_schema == "INFORMATION_SCHEMA"))
        and expression.name in _INFO_SCHEMA_VIEWS
    ):
        expression.set("this", exp.Identifier(this=f"_FS_{expression.name}", quoted=False))
        expression.set("db", exp.Identifier(this="_FS_INFORMATION_SCHEMA", quoted=False))
    return expression


def current_version(expression: Expr) -> Expr:
    """Return a Snowflake-compatible server version string instead of the DuckDB version."""
    if isinstance(expression, exp.CurrentVersion):
        return exp.Literal(this=SERVER_VERSION, is_string=True)
    return expression


def current_database_schema(expression: Expr) -> Expr:
    """Decode Plane-16 PUA identifiers and hide DuckDB's internal memory/main defaults."""
    if isinstance(expression, (exp.CurrentDatabase, exp.CurrentSchema)):
        fn, default = (
            ("current_database()", "memory")
            if isinstance(expression, exp.CurrentDatabase)
            else ("current_schema()", "main")
        )
        decoded = sqlglot.parse_one(f"CASE WHEN {fn} = '{default}' THEN NULL ELSE {sql_decode(fn)} END", read="duckdb")
        if isinstance(expression.parent, exp.Select):
            return exp.Alias(this=decoded, alias=exp.Identifier(this=fn, quoted=True))
        return decoded
    return expression


def lower_data_type(expression: Expr) -> Expr:
    """Single-pass Snowflake -> DuckDB DataType lowering.

    Handles:
      - ARRAY / OBJECT / VARIANT (including structured forms) -> JSON
      - TIMESTAMP_NTZ -> TIMESTAMP (microsecond precision to avoid DuckDB #7980)
      - FLOAT -> DOUBLE (Snowflake floats are 64-bit)
      - INT / SMALLINT / TINYINT / DECIMAL() / DECIMAL(38, 0) -> BIGINT
    """
    if not isinstance(expression, exp.DataType):
        return expression

    kind = expression.this
    if kind in _SEMI_STRUCTURED_TYPES:
        return exp.DataType(this=exp.DataType.Type.JSON, nested=False)
    if kind == exp.DataType.Type.TIMESTAMPNTZ:
        return exp.DataType(this=exp.DataType.Type.TIMESTAMP)
    if kind == exp.DataType.Type.FLOAT:
        expression.args["this"] = exp.DataType.Type.DOUBLE
        return expression
    if kind in _INTEGER_TYPES or (
        kind == exp.DataType.Type.DECIMAL and (not expression.expressions or expression.expressions == _NUMBER_38_0)
    ):
        return exp.DataType(this=exp.DataType.Type.BIGINT, nested=False, prefix=False)
    return expression
