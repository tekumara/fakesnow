"""Parse Snowflake SQL with Snowflake-compatible syntax errors, and generate DuckDB SQL."""

import snowflake.connector.errors
import sqlglot
from sqlglot import Expr, exp
from sqlglot.dialects.duckdb import DuckDB
from sqlglot.errors import ParseError

# Snowflake rejects these as unquoted table, column and alias names, and so does DuckDB unless they're quoted.
# sqlglot quotes them for DuckDB, which would accept them, so never quote them. Some other words Snowflake's
# documentation lists as reserved, such as WINDOW, CASE and JOIN, aren't here: Snowflake accepts them as table and
# column names in CREATE TABLE.
SNOWFLAKE_REJECTED_UNQUOTED_NAMES = {
    "by",
    "check",
    "create",
    "group",
    "ilike",
    "in",
    "is",
    "like",
    "null",
    "qualify",
    "tablesample",
    "all",
    "any",
    "column",
    "order",
    "some",
    "table",
    "to",
    "unique",
}


class FakesnowDuckDB(DuckDB):
    """DuckDB, leaving unquoted the names Snowflake rejects unquoted, such as QUALIFY, so DuckDB rejects them too."""

    class Generator(DuckDB.Generator):
        RESERVED_KEYWORDS = DuckDB.Generator.RESERVED_KEYWORDS - SNOWFLAKE_REJECTED_UNQUOTED_NAMES


def check_table_names(expression: Expr) -> None:
    """Reject an unquoted table name Snowflake rejects, before the session catalog renames temporary tables.

    Only a name's first part is checked, as DuckDB accepts a reserved word after a dot.
    """
    for table in expression.find_all(exp.Table):
        first = next((part for part in (table.args.get("catalog"), table.args.get("db"), table.this) if part), None)
        check_unquoted_name(first)


def check_unquoted_name(name: Expr | None) -> None:
    """Reject a name Snowflake rejects unquoted, such as GROUP or NULL."""
    if isinstance(name, exp.Null) or (
        isinstance(name, exp.Identifier) and not name.quoted and name.name.lower() in SNOWFLAKE_REJECTED_UNQUOTED_NAMES
    ):
        raise snowflake.connector.errors.ProgrammingError(
            msg=f"SQL compilation error:\nsyntax error unexpected '{name.sql()}'.", errno=1003, sqlstate="42000"
        )


def parse(command: str) -> list[Expr | None]:
    try:
        return sqlglot.parse(command, read="snowflake")
    except ParseError as error:
        raise syntax_error(error) from None


def parse_one(command: str) -> Expr:
    try:
        return sqlglot.parse_one(command, read="snowflake")
    except ParseError as error:
        raise syntax_error(error) from None


def syntax_error(error: ParseError) -> snowflake.connector.errors.ProgrammingError:
    # Strip terminal highlighting from SQLGlot's error message.
    message = str(error).replace("\x1b[4m", "").replace("\x1b[0m", "")
    return snowflake.connector.errors.ProgrammingError(msg=message, errno=1003, sqlstate="42000")
