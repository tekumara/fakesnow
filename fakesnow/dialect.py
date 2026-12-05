"""Parse Snowflake SQL with Snowflake-compatible syntax errors."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, ClassVar

import snowflake.connector.errors
import sqlglot
from sqlglot import Expr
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
