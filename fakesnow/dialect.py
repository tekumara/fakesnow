"""Parse Snowflake SQL with Snowflake-compatible syntax errors, and generate DuckDB SQL."""

from typing import ClassVar

import snowflake.connector.errors
import sqlglot
from sqlglot import Expr, TokenType, exp
from sqlglot.dialects.duckdb import DuckDB
from sqlglot.dialects.snowflake import Snowflake
from sqlglot.errors import ParseError


class _Snowflake(Snowflake):
    class Parser(Snowflake.Parser):
        # DuckDB accepts unquoted ROWS as an identifier/alias, whereas Snowflake reserves it.
        # RESERVED_TOKENS blocks explicit `AS rows` (which otherwise takes _advance_any());
        # removing from the alias/id token sets blocks unquoted `rows` without AS.
        RESERVED_TOKENS: ClassVar[set[TokenType]] = Snowflake.Parser.RESERVED_TOKENS | {TokenType.ROWS}
        ID_VAR_TOKENS: ClassVar[set[TokenType]] = Snowflake.Parser.ID_VAR_TOKENS - {TokenType.ROWS}
        TABLE_ALIAS_TOKENS: ClassVar[set[TokenType]] = Snowflake.Parser.TABLE_ALIAS_TOKENS - {TokenType.ROWS}
        ALIAS_TOKENS: ClassVar[set[TokenType]] = Snowflake.Parser.ALIAS_TOKENS - {TokenType.ROWS}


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
