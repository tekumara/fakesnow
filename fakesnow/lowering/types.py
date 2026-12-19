"""Identifier normalization and INFORMATION_SCHEMA redirection."""

from __future__ import annotations

from sqlglot import Expr, exp

from fakesnow.backend import encode_ident

_INFO_SCHEMA_VIEWS = frozenset({"COLUMNS", "TABLES", "VIEWS", "SCHEMATA", "LOAD_HISTORY", "DATABASES"})


def upper_case_unquoted_identifiers(expression: Expr) -> Expr:
    """Upper-case unquoted identifiers and PUA-encode lowercase letters in quoted identifiers.

    Snowflake resolves unquoted identifiers as upper case and quoted identifiers case-sensitively,
    while DuckDB resolves all identifiers case-insensitively on ASCII a-z.
    """
    if isinstance(expression, exp.Identifier) and isinstance(expression.this, str):
        updated = encode_ident(expression.this) if expression.quoted else expression.this.upper()
        if updated != expression.this:
            new = expression.copy()
            new.set("this", updated)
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
