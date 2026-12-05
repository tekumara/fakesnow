from __future__ import annotations

import contextlib
import importlib
import json
import re
import struct
import uuid
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, Literal

import duckdb
import snowflake.connector.pandas_tools
from duckdb import DuckDBPyConnection
from snowflake.connector.errors import ProgrammingError
from snowflake.connector.pandas_tools import build_location_helper
from sqlglot import exp

from fakesnow.conn import FakeSnowflakeConnection

if TYPE_CHECKING:
    # don't require pandas or numpy at import time
    import numpy as np
    import pandas as pd


# The connector's check of a column name used with quote_identifiers=False, which both connectors keep private.
try:  # Connector 5.x
    _column_identifier = getattr(
        importlib.import_module("snowflake.connector._internal.write_pandas_operation"), "sql_column_identifier", None
    )
except ModuleNotFoundError as e:  # Connector 4.x, which checks from 4.8.1
    if e.name not in {"snowflake.connector._internal", "snowflake.connector._internal.write_pandas_operation"}:
        raise
    _column_identifier = getattr(snowflake.connector.pandas_tools, "_sql_column_identifier", None)


CopyResult = tuple[
    str,
    str,
    int,
    int,
    int,
    int,
    str | None,
    int | None,
    int | None,
    str | None,
]

WritePandasResult = tuple[
    bool,
    int,
    int,
    Sequence[CopyResult],
]


def sql_type(dtype: np.dtype | pd.api.extensions.ExtensionDtype, *, use_logical_type: bool = False) -> str:
    import pandas as pd

    if pd.api.types.is_bool_dtype(dtype):
        return "BOOLEAN"
    elif pd.api.types.is_integer_dtype(dtype):
        return "NUMBER"
    elif str(dtype) == "float16":
        # snowflake's infer_schema returns no columns for a staged half float under USE_LOGICAL_TYPE
        if not use_logical_type:
            return "BINARY"
    elif pd.api.types.is_float_dtype(dtype):
        return "FLOAT"
    elif pd.api.types.is_string_dtype(dtype):
        return "VARCHAR"
    elif isinstance(dtype, pd.CategoricalDtype):
        # parquet stages a category as a dictionary of its own type, which is what snowflake infers
        return sql_type(dtype.categories.dtype, use_logical_type=use_logical_type)
    elif use_logical_type and pd.api.types.is_datetime64_any_dtype(dtype):
        # https://docs.snowflake.com/en/sql-reference/sql/create-file-format#label-parquet-format-type-options
        return "TIMESTAMP_LTZ" if isinstance(dtype, pd.DatetimeTZDtype) else "TIMESTAMP_NTZ"
    elif use_logical_type and _is_time(dtype):
        return "TIME"

    raise NotImplementedError(f"sql_type {dtype=} {use_logical_type=}")


def _is_time(dtype: np.dtype | pd.api.extensions.ExtensionDtype) -> bool:
    # pandas has no time dtype of its own, only an arrow-backed one
    import pandas as pd
    import pyarrow as pa

    return isinstance(dtype, pd.ArrowDtype) and pa.types.is_time(dtype.pyarrow_dtype)


def write_pandas(
    conn: FakeSnowflakeConnection,
    df: pd.DataFrame,
    table_name: str,
    database: str | None = None,
    schema: str | None = None,
    chunk_size: int | None = None,
    compression: str = "gzip",
    on_error: str = "abort_statement",
    parallel: int = 4,
    quote_identifiers: bool = True,
    auto_create_table: bool = False,
    create_temp_table: bool = False,
    overwrite: bool = False,
    table_type: Literal["", "temp", "temporary", "transient"] = "",
    use_logical_type: bool | None = None,
    **kwargs: Any,
) -> WritePandasResult:
    if not quote_identifiers and _column_identifier:
        # the installed connector's check, raised before any SQL is sent
        for col in df.columns:
            _column_identifier(str(col), False)

    # qualify the name as the installed connector does: connector 5 quotes each part, doubling any embedded quotes,
    # while connector 4 adds quotes to a part only where it doesn't already start or end with one
    location = build_location_helper(database, schema, table_name, quote_identifiers)
    # fail on a name Snowflake can't resolve before changing anything
    parts = _resolve_table(location, creates=auto_create_table or overwrite)
    if "" in parts:
        raise _empty_name_error(conn, parts, auto_create_table=auto_create_table, overwrite=overwrite)
    this, db, catalog = [*reversed(parts), None, None][:3]
    table = exp.table_(this, db, catalog, quoted=True)
    name = table.sql(dialect="snowflake")

    target_table, target = table, name
    if auto_create_table:
        cols = [
            f"{_quote(c) if quote_identifiers else c} {sql_type(t, use_logical_type=bool(use_logical_type))}"
            for c, t in df.dtypes.to_dict().items()
        ]

        if overwrite:
            # like the connector, load a new table and then swap it in for the one it replaces, so its schema
            # matches the dataframe. Create it beside that table: on Snowflake the connector's rename can move a
            # table into another schema, but DuckDB's rename can't.
            target_table = table.copy()
            target_table.set(
                "this", exp.to_identifier(f"__WRITE_PANDAS_TABLE_{uuid.uuid4().hex[:16].upper()}", quoted=True)
            )
            target = target_table.sql(dialect="snowflake")

        conn.cursor().execute(f"CREATE TABLE IF NOT EXISTS {target} ({','.join(cols)})")
    elif overwrite:
        # overwrite truncates the existing table before loading
        conn.cursor().execute(f"TRUNCATE TABLE {name}")

    try:
        duckdb_target = _duckdb_target(conn, target_table)
        count = _insert_df(conn._duck_conn, df, duckdb_target, quote_identifiers=quote_identifiers)  # noqa: SLF001
        if target != name:
            conn.cursor().execute(f"DROP TABLE IF EXISTS {name}")
            conn.cursor().execute(f"ALTER TABLE {target} RENAME TO {name}")
    except Exception:
        if target != name:
            # as in connector 5, a failure to clean up doesn't hide the original error. Connector 4 doesn't guard
            # its drop, so there a failed drop's error replaces the original.
            with contextlib.suppress(Exception):
                conn.cursor().execute(f"DROP TABLE IF EXISTS {target}")
        raise

    # mocks https://docs.snowflake.com/en/sql-reference/sql/copy-into-table.html#output
    mock_copy_results = [("fakesnow/file0.txt", "LOADED", count, count, 1, 0, None, None, None, None)]

    # return success
    return (True, len(mock_copy_results), count, mock_copy_results)


# the connector binds a table name to IDENTIFIER(?), which takes unquoted and quoted names separated by dots, with
# whitespace and comments around them. Only what Snowflake was seen to accept is accepted: its whitespace is space, tab,
# newline and carriage return, and a -- or // comment ends at a newline or carriage return.
_UNQUOTED = re.compile(r"[A-Za-z_][A-Za-z0-9_$]*")
_QUOTED = re.compile(r'"((?:[^"]|"")*)"')
_UPPER_CASE = re.compile(r"[A-Z_][A-Z0-9_$]*")
_SPACE = re.compile(r"(?:[ \t\n\r]|/\*.*?\*/|(?:--|//)[^\n\r]*)*", re.DOTALL)
# Snowflake names a character it doesn't take, such as a vertical tab or é, with the character after it
_TOKEN = re.compile(r'"(?:[^"]|"")*"|[0-9]+|[A-Za-z_$][A-Za-z0-9_$]*|#.?|[!-~]|..?', re.DOTALL)
# the name may itself be identifier('x') or identifier($$x$$), which IDENTIFIER() resolves to x
_STRING = re.compile(r"'((?:[^']|'')*)'|\$\$(.*?)\$\$", re.DOTALL)


def _resolve_table(name: str, *, creates: bool) -> list[str]:
    """Resolve a table name to its parts as Snowflake's IDENTIFIER() does, so an unquoted name may be a word
    Snowflake reserves in SQL, such as qualify, while a name that isn't unquoted or quoted parts, such as my-table,
    fails. creates is whether the connector creates or truncates the table, which changes the error for too many parts.
    """
    pos = _skip_space(name, 0)
    if pos == len(name):
        raise ProgrammingError(
            msg=f"SQL compilation error: error line 0 at position -1\ninvalid identifier '{name}'",
            errno=904,
            sqlstate="42000",
        )
    if call := _identifier_call(name, pos):
        literal_pos, literal, inner = call
        try:
            return _resolve_table(inner, creates=creates)
        except ProgrammingError as error:
            if error.errno not in (904, 1003):
                raise
            line, position = _line_position(name, literal_pos)
            raise ProgrammingError(
                msg=f"SQL compilation error: error line {line} at position {position}\ninvalid identifier '{literal}'",
                errno=904,
                sqlstate="42000",
            ) from None

    parts: list[str] = []
    while True:
        pos = _skip_space(name, pos)
        if quoted := _QUOTED.match(name, pos):
            parts.append(quoted.group(1).replace('""', '"'))
            pos = quoted.end()
        elif (unquoted := _UNQUOTED.match(name, pos)) and unquoted.group() != "_":
            # Snowflake takes _ only as part of a longer name
            parts.append(unquoted.group().upper())
            pos = unquoted.end()
        else:
            raise _syntax_error(name, pos)
        pos = _skip_space(name, pos)
        if pos == len(name):
            break
        if name[pos] != ".":
            raise _syntax_error(name, pos)
        pos += 1

    if len(parts) > 3:
        if creates:
            # as Snowflake reports for the connector's CREATE TABLE IF NOT EXISTS or TRUNCATE TABLE
            raise ProgrammingError(
                msg="SQL compilation error:\nObject does not exist, or operation cannot be performed.",
                errno=2043,
                sqlstate="02000",
            )
        raise _table_does_not_exist(parts)
    return parts


def _identifier_call(name: str, pos: int) -> tuple[int, str, str] | None:
    """If name is identifier('x') from pos, the position and text of its string literal, and x."""
    word = _UNQUOTED.match(name, pos)
    if not word or word.group().lower() != "identifier":
        return None
    pos = _skip_space(name, word.end())
    if not name.startswith("(", pos):
        return None
    literal_pos = _skip_space(name, pos + 1)
    if not (literal := _STRING.match(name, literal_pos)):
        raise _syntax_error(name, literal_pos)
    single, dollar = literal.groups()
    if single is not None and "\\" in single:
        # Snowflake decodes escapes such as \x42 in the string, which fakesnow doesn't, so it can't tell the table
        raise NotImplementedError("write_pandas with a backslash in identifier('...')")
    pos = _skip_space(name, literal.end())
    if not name.startswith(")", pos):
        raise _syntax_error(name, pos)
    pos = _skip_space(name, pos + 1)
    if pos != len(name):
        raise _syntax_error(name, pos)
    return literal_pos, literal.group(), single.replace("''", "'") if single is not None else dollar


def _skip_space(name: str, pos: int) -> int:
    """The position after any whitespace and comments at pos."""
    space = _SPACE.match(name, pos)
    return space.end() if space else pos


def _line_position(name: str, pos: int) -> tuple[int, int]:
    """Snowflake's line number and position within that line, for an offset into name."""
    return name.count("\n", 0, pos) + 1, pos - (name.rfind("\n", 0, pos) + 1)


def _syntax_error(name: str, pos: int) -> ProgrammingError:
    """Snowflake's error for the token at pos, or for an unterminated comment or quoted name."""
    unterminated_quote = name.startswith('"', pos) and not _QUOTED.match(name, pos) and pos + 1 < len(name)
    if name.startswith("/*", pos) or unterminated_quote:
        line, position = _line_position(name, len(name))
        msg = f"parse error line {line} at position {position} near '<EOF>'."
    else:
        token = token_match.group() if (token_match := _TOKEN.match(name, pos)) else "<EOF>"
        line, position = _line_position(name, pos)
        msg = f"syntax error line {line} at position {position} unexpected '{token}'."
    return ProgrammingError(msg=f"SQL compilation error:\n{msg}", errno=1003, sqlstate="42000")


def _empty_name_error(
    conn: FakeSnowflakeConnection, parts: list[str], *, auto_create_table: bool, overwrite: bool
) -> Exception:
    """Snowflake's error for a name with an empty part, such as the "" connector 5 makes of schema=""."""
    if not auto_create_table and not overwrite:
        # as for the connector's COPY INTO a missing table
        return _table_does_not_exist(parts)
    # creating or truncating the table first needs its database and schema
    database, schema = [None, None, *parts][-3:-1]
    if database == "":
        return _does_not_exist("Database", '""', sqlstate="02000")
    if schema == "":
        return _does_not_exist("Schema", f'{_display(database or conn.database or "")}.""', sqlstate="02000")
    if auto_create_table:
        # Snowflake creates a table named "", which DuckDB can't name
        return NotImplementedError('write_pandas with auto_create_table into a table named ""')
    # overwrite truncates the table, as connector 4 does
    shown = ".".join(_display(part) for part in [database or conn.database or "", schema or conn.schema or "", ""])
    return _does_not_exist("Table", shown, sqlstate="42S02")


def _does_not_exist(kind: str, shown: str, *, sqlstate: str) -> ProgrammingError:
    return ProgrammingError(
        msg=f"SQL compilation error:\n{kind} '{shown}' does not exist or not authorized.", errno=2003, sqlstate=sqlstate
    )


def _table_does_not_exist(parts: list[str]) -> ProgrammingError:
    # Snowflake names the table as given, quoting a part only where it isn't a valid upper-case unquoted name
    shown = ".".join(_display(part) for part in parts)
    return ProgrammingError(msg=f"SQL compilation error:\nTable '{shown}' does not exist", errno=1757, sqlstate="42601")


def _display(name: str) -> str:
    """A name as Snowflake shows it in an error message, which doesn't double a double quote inside it."""
    return name if _UPPER_CASE.fullmatch(name) else f'"{name}"'


def _duckdb_target(conn: FakeSnowflakeConnection, table: exp.Table) -> str:
    """The DuckDB table an INSERT into table writes to, which is a temporary table if one shadows it."""
    bound = conn.catalog.prepare(exp.Insert(this=table), conn.database, conn.schema)
    target = bound.expression.this.sql(dialect="duckdb")
    try:
        conn._duck_conn.execute(f"SELECT 1 FROM {target} LIMIT 0")  # noqa: SLF001
    except duckdb.CatalogException:
        # as Snowflake reports for the connector's COPY INTO a missing table or schema
        parts = [part.name for part in (table.args.get("catalog"), table.args.get("db"), table.this) if part]
        raise _table_does_not_exist(parts) from None
    return target


def _quote(name: object) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def _insert_df(duck_conn: DuckDBPyConnection, df: pd.DataFrame, table_name: str, *, quote_identifiers: bool) -> int:
    import pandas as pd

    # The connector's COPY has an explicit target column list, not MATCH_BY_COLUMN_NAME.
    # DuckDB ignores identifier case even with quotes, so check the target's exact names first.
    target_columns = {row[0] for row in duck_conn.execute(f"DESCRIBE {table_name}").fetchall()}
    columns = [str(col) if quote_identifiers else str(col).upper() for col in df.columns]
    for col in columns:
        if col not in target_columns:
            # as Snowflake shows it, so a dataframe column ID is 'ID' even when quoted
            raise ProgrammingError(msg=f"invalid identifier '{_display(col)}'", errno=904, sqlstate="42000")

    # Objects in dataframes are written as parquet structs, and snowflake loads parquet structs as json strings.
    # Whereas duckdb analyses a dataframe see https://duckdb.org/docs/api/python/data_ingestion.html#pandas-dataframes--object-columns
    # and converts a object to the most specific type possible, eg: dict -> STRUCT, MAP or varchar, and list -> LIST
    # For dicts see https://github.com/duckdb/duckdb/pull/3985 and https://github.com/duckdb/duckdb/issues/9510
    #
    # When the rows have dicts with different keys there isn't a single STRUCT that can cover them, so the type is
    # varchar and value a string containing a struct representation. In order to support dicts with different keys
    # we first convert the dicts to json strings. A pity we can't do something inside duckdb and avoid the dataframe
    # copy and transform in python.

    df = df.copy()

    # Snowflake loads staged half floats as their two-byte IEEE-754 representation.
    for col in df.select_dtypes(include=["float16"]).columns:
        df[col] = df[col].map(lambda value: struct.pack("<e", value) if pd.notna(value) else None)

    # Identify columns of type object
    object_cols = df.select_dtypes(include=["object"]).columns

    # Apply json.dumps to these columns
    for col in object_cols:
        # don't jsonify string
        df[col] = df[col].apply(lambda x: json.dumps(x) if isinstance(x, (dict, list)) else x)

    # columns are resolved to the target's names above, so quote them even with quote_identifiers=False
    escaped_cols = ",".join(_quote(col) for col in columns)
    duck_conn.execute(f"INSERT INTO {table_name}({escaped_cols}) SELECT * FROM df")

    return duck_conn.fetchall()[0][0]
