"""Parse Snowflake SQL with Snowflake-compatible syntax errors."""

from typing import ClassVar

import snowflake.connector.errors
import sqlglot
from sqlglot import Expr
from sqlglot.dialects.snowflake import Snowflake
from sqlglot.errors import ParseError


# TODO: remove once sqlglot adds "INDEXES" to SCHEMA_KINDS: https://github.com/tobymao/sqlglot/issues/9614
class _Snowflake(Snowflake):
    class Parser(Snowflake.Parser):
        SCHEMA_KINDS: ClassVar[set[str]] = {*Snowflake.Parser.SCHEMA_KINDS, "INDEXES"}
        # sqlglot has no grammar for DESCRIBE USER. Treating USER as a describe style parses it
        # as exp.Describe(style="USER") with the user name as the target.
        DESCRIBE_STYLES: ClassVar[set[str]] = {*Snowflake.Parser.DESCRIBE_STYLES, "USER"}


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
