"""Parse Snowflake SQL with Snowflake-compatible syntax errors, and generate DuckDB SQL."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, ClassVar

import snowflake.connector.errors
import sqlglot
from sqlglot import Expr, exp
from sqlglot.dialects.duckdb import DuckDB
from sqlglot.dialects.snowflake import Snowflake
from sqlglot.errors import ParseError
from sqlglot.trie import new_trie


# TODO: remove once sqlglot supports SHOW INDEXES: https://github.com/tobymao/sqlglot/issues/9509
class _Snowflake(Snowflake):
    class Parser(Snowflake.Parser):
        SCHEMA_KINDS: ClassVar[set[str]] = {*Snowflake.Parser.SCHEMA_KINDS, "INDEXES"}
        SHOW_PARSERS: ClassVar[dict[str, Callable[..., Any]]] = {
            **Snowflake.Parser.SHOW_PARSERS,
            "INDEXES": lambda self: self._parse_show_snowflake("INDEXES"),
            "TERSE INDEXES": lambda self: self._parse_show_snowflake("INDEXES", terse=True),
        }
        SHOW_TRIE: ClassVar[dict[Any, Any]] = new_trie(tuple(k.split(" ")) for k in SHOW_PARSERS)


# Snowflake rejects these as unquoted names, and so does DuckDB unless sqlglot quotes them.
SNOWFLAKE_RESERVED_NAMES = frozenset(
    {
        "all",
        "any",
        "by",
        "check",
        "column",
        "create",
        "group",
        "ilike",
        "in",
        "is",
        "null",
        "order",
        "qualify",
        "some",
        "table",
        "tablesample",
        "to",
        "unique",
    }
)


class FakesnowDuckDB(DuckDB):
    """DuckDB, leaving unquoted the names Snowflake reserves so DuckDB rejects them too."""

    class Generator(DuckDB.Generator):
        RESERVED_KEYWORDS = DuckDB.Generator.RESERVED_KEYWORDS - SNOWFLAKE_RESERVED_NAMES

        def dynamicidentifier_sql(self, expression: exp.DynamicIdentifier) -> str:
            this = expression.this
            if this and this.is_string and "expressions" not in expression.args:
                # IDENTIFIER() holds a name, not SQL, so quote reserved words inside it like DuckDB does.
                return sqlglot.maybe_parse(this.name).sql(DuckDB)
            return super().dynamicidentifier_sql(expression)


def parse(command: str) -> list[Expr | None]:
    try:
        return sqlglot.parse(command, read=_Snowflake)
    except ParseError as error:
        raise syntax_error(error) from None


def parse_one(command: str) -> Expr:
    try:
        return sqlglot.parse_one(command, read=_Snowflake)
    except ParseError as error:
        raise syntax_error(error) from None


def syntax_error(error: ParseError) -> snowflake.connector.errors.ProgrammingError:
    # Strip terminal highlighting from SQLGlot's error message.
    message = str(error).replace("\x1b[4m", "").replace("\x1b[0m", "")
    return snowflake.connector.errors.ProgrammingError(msg=message, errno=1003, sqlstate="42000")
