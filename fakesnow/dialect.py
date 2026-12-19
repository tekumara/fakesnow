"""Parse Snowflake SQL with Snowflake-compatible syntax errors."""

from __future__ import annotations

from typing import ClassVar

import snowflake.connector.errors
import sqlglot
from sqlglot import Expr, exp
from sqlglot.dialects.snowflake import Snowflake
from sqlglot.errors import ParseError

from fakesnow.types import StatementType

_STATEMENT_TYPES: dict[type[Expr], StatementType] = {
    exp.Select: StatementType.SELECT,
    exp.Insert: StatementType.INSERT,
    exp.MultitableInserts: StatementType.MULTI_INSERT,
    exp.Update: StatementType.UPDATE,
    exp.Delete: StatementType.DELETE,
    exp.Merge: StatementType.MERGE,
    exp.Copy: StatementType.COPY,
    exp.Show: StatementType.SHOW,
    exp.Describe: StatementType.DESCRIBE,
    exp.Create: StatementType.DDL,
    exp.Drop: StatementType.DDL,
    exp.Alter: StatementType.DDL,
    exp.TruncateTable: StatementType.DDL,
    exp.Commit: StatementType.TCL,
    exp.Rollback: StatementType.TCL,
    exp.Transaction: StatementType.TCL,
    exp.Use: StatementType.USE,
}


# TODO: remove once sqlglot adds "INDEXES" to SCHEMA_KINDS: https://github.com/tobymao/sqlglot/issues/9614
class _Snowflake(Snowflake):
    class Parser(Snowflake.Parser):
        SCHEMA_KINDS: ClassVar[set[str]] = {*Snowflake.Parser.SCHEMA_KINDS, "INDEXES"}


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


def statement_type_of(expression: Expr) -> StatementType:
    """Return Snowflake's StatementType for a parsed AST."""
    return _STATEMENT_TYPES.get(type(expression), StatementType.UNKNOWN)


def syntax_error(error: ParseError) -> snowflake.connector.errors.ProgrammingError:
    # Strip terminal highlighting from SQLGlot's error message.
    message = str(error).replace("\x1b[4m", "").replace("\x1b[0m", "")
    return snowflake.connector.errors.ProgrammingError(msg=message, errno=1003, sqlstate="42000")
