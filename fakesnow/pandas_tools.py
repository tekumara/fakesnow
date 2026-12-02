from __future__ import annotations

import json
import re
import struct
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, Literal

import snowflake.connector
from duckdb import DuckDBPyConnection
from snowflake.connector.pandas_tools import build_location_helper
from sqlglot import exp

from fakesnow.conn import FakeSnowflakeConnection

if TYPE_CHECKING:
    # don't require pandas or numpy at import time
    import numpy as np
    import pandas as pd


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
    if database is not None and schema is None:
        # the connector refuses this before anything else
        raise snowflake.connector.errors.ProgrammingError(msg=_SCHEMA_REQUIRED)
    location = build_location_helper(database, schema, table_name, quote_identifiers)
    # the connector creates its temporary stage where the database and schema arguments name
    stage = build_location_helper(database, schema, "STAGE", quote_identifiers)
    table, stage_table = _table(location), _table(stage)
    if (
        table is None
        or stage_table is None
        or any(part is not None and not part.strip() for part in (database, schema))
    ):
        # a location that isn't plainly written, eg: a-b, DB..T or an empty part, is handled as before
        return _write_pandas_as_before(
            conn, df, table_name, database, schema, auto_create_table, overwrite, use_logical_type
        )

    # the connector checks the column names before anything is created or written
    columns = [_column(str(c), quote_identifiers) for c in df.columns]
    name = _quoted(table).sql(dialect="snowflake")
    # connector 5 creates the table to overwrite when it doesn't exist
    creates = auto_create_table or (overwrite and _CONNECTOR_5)
    # overwrite drops and recreates the table, so its schema matches the dataframe, otherwise the connector creates
    # the table IF NOT EXISTS, which leaves one that exists as it is, whatever its columns and the dataframe's dtypes
    replaces = overwrite and auto_create_table
    _check_location(conn, table, stage_table, creates=creates, replaces=replaces, appends=not (creates or overwrite))

    if creates and (replaces or not conn.catalog.permanent_relation_exists(table, conn.database, conn._schema)):  # noqa: SLF001
        cols = [
            f"{c} {sql_type(t, use_logical_type=bool(use_logical_type))}"
            for c, t in zip(columns, df.dtypes, strict=True)
        ]

        if replaces:
            conn.cursor().execute(f"DROP TABLE IF EXISTS {name}")

        conn.cursor().execute(f"CREATE TABLE IF NOT EXISTS {name} ({','.join(cols)})")

    if overwrite and not auto_create_table:
        # overwrite truncates the existing table before loading
        conn.cursor().execute(f"TRUNCATE TABLE {name}")

    # the table the session catalog resolves, eg: a temporary one that shadows a permanent one, checked as an
    # INSERT target, so a table that only exists under another case isn't written
    conn.cursor().check_identifier_case(exp.Insert(this=table))
    target = conn.catalog.write_target_sql(_quoted(table), conn.database, conn._schema)  # noqa: SLF001
    count = _insert_df(conn._duck_conn, df, target)  # noqa: SLF001

    # mocks https://docs.snowflake.com/en/sql-reference/sql/copy-into-table.html#output
    mock_copy_results = [("fakesnow/file0.txt", "LOADED", count, count, 1, 0, None, None, None, None)]

    # return success
    return (True, len(mock_copy_results), count, mock_copy_results)


_CONNECTOR_5 = int(snowflake.connector.__version__.split(".")[0]) >= 5


_SCHEMA_REQUIRED = (
    "schema must be provided when database is specified"
    if _CONNECTOR_5
    else "Schema has to be provided to write_pandas when a database is provided"
)


def _write_pandas_as_before(
    conn: FakeSnowflakeConnection,
    df: pd.DataFrame,
    table_name: str,
    database: str | None,
    schema: str | None,
    auto_create_table: bool,
    overwrite: bool,
    use_logical_type: bool | None,
) -> WritePandasResult:
    """write_pandas as it was before table names followed Snowflake's case rules, for a location _table doesn't
    take, which it neither quotes nor checks."""
    name = table_name
    if schema:
        name = f"{schema}.{name}"
    if database:
        name = f"{database}.{name}"

    if auto_create_table:
        cols = [f"{c} {sql_type(t, use_logical_type=bool(use_logical_type))}" for c, t in df.dtypes.to_dict().items()]

        if overwrite:
            # overwrite drops and recreates the table, so its schema matches the dataframe
            conn.cursor().execute(f"DROP TABLE IF EXISTS {name}")

        conn.cursor().execute(f"CREATE TABLE IF NOT EXISTS {name} ({','.join(cols)})")
    elif overwrite:
        # overwrite truncates the existing table before loading
        conn.cursor().execute(f"TRUNCATE TABLE {name}")

    count = _insert_df(conn._duck_conn, df, name, escape_quotes=False)  # noqa: SLF001

    # mocks https://docs.snowflake.com/en/sql-reference/sql/copy-into-table.html#output
    mock_copy_results = [("fakesnow/file0.txt", "LOADED", count, count, 1, 0, None, None, None, None)]

    # return success
    return (True, len(mock_copy_results), count, mock_copy_results)


def _column(name: str, quote_identifiers: bool) -> str:
    """A column's name as the connector writes it: quoted when quote_identifiers, so "a b" names the column created as
    "a b", otherwise as it is, which the connector refuses unless it's a valid unquoted identifier."""
    if quote_identifiers:
        return '"' + name.replace('"', '""') + '"'
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_$]*", name):
        msg = (
            f"Column name {name!r} is not a valid unquoted identifier. Use quote_identifiers=True to allow other names."
            if _CONNECTOR_5
            else f"Invalid unquoted identifier {name!r}. Column names used with quote_identifiers=False must be "
            "valid Snowflake unquoted identifiers (letter or underscore, then letters, digits, underscores, or dollar "
            "signs). Set quote_identifiers=True to use arbitrary column names."
        )
        raise snowflake.connector.errors.ProgrammingError(msg=msg)
    return name


# a part of a plainly written location: a valid unquoted identifier, or a non-empty quoted one
_PART = re.compile(r'([A-Za-z_][A-Za-z0-9_$]*)|"((?:[^"]|"")+)"')


def _table(location: str) -> exp.Table | None:
    """The table `location` names, if it's plainly written: one to three parts separated by dots, each a valid unquoted
    identifier, which names it in upper case, or a non-empty quoted one, without whitespace or comments around them.
    None for any other location, eg: a-b, DB..T, .T or an empty part."""
    parts: list[exp.Identifier] = []
    pos = 0
    while True:
        part = _PART.match(location, pos)
        # Snowflake takes _ only as part of a longer name
        if not part or part.group() == "_":
            return None
        unquoted, quoted = part.groups()
        parts.append(
            exp.Identifier(this=unquoted.upper(), quoted=False)
            if unquoted is not None
            else exp.Identifier(this=quoted.replace('""', '"'), quoted=True)
        )
        pos = part.end()
        if pos == len(location):
            break
        if location[pos] != ".":
            return None
        pos += 1
    if len(parts) > 3:
        return None
    this, db, catalog = [*reversed(parts), None, None][:3]
    return exp.Table(this=this, db=db, catalog=catalog)


def _quoted(table: exp.Table) -> exp.Table:
    """`table` with each part quoted, which names the same table, so a part may be a word SQL reserves, eg: SELECT."""
    quoted = table.copy()
    for identifier in quoted.find_all(exp.Identifier):
        identifier.set("quoted", True)
    return quoted


def _check_location(
    conn: FakeSnowflakeConnection,
    table: exp.Table,
    stage: exp.Table,
    *,
    creates: bool,
    replaces: bool,
    appends: bool,
) -> None:
    """Fail as Snowflake does before anything is created, dropped, truncated or written: without a current
    database or schema for the connector's temporary stage, or for a database or schema not named exactly."""
    # the connector first creates a temporary stage where its database and schema arguments name, or where that fails,
    # eg: as the schema doesn't exist, in the current schema, which needs a current database and schema too
    beside = conn.catalog.write_schema_exists(stage, conn.database, conn._schema)  # noqa: SLF001
    conn.cursor().check_db_and_schema(
        exp.Insert(this=stage if beside else exp.Table(this=stage.this)), cmd="CREATE TEMPSTAGE"
    )
    # Snowflake names a part in upper case unquoted
    named = table.copy()
    for identifier in named.find_all(exp.Identifier):
        if re.fullmatch(r"[A-Z_][A-Z0-9_$]*", identifier.name):
            identifier.set("quoted", False)
    conn.catalog.check_write_location(
        named,
        conn.database,
        conn._schema,  # noqa: SLF001
        creates=creates,
        replaces=replaces,
        appends=appends,
    )


def _insert_df(duck_conn: DuckDBPyConnection, df: pd.DataFrame, table_name: str, *, escape_quotes: bool = True) -> int:
    import pandas as pd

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

    escaped_cols = ",".join(
        _column(str(col), quote_identifiers=True) if escape_quotes else f'"{col}"' for col in df.columns.to_list()
    )
    duck_conn.execute(f"INSERT INTO {table_name}({escaped_cols}) SELECT * FROM df")

    return duck_conn.fetchall()[0][0]
