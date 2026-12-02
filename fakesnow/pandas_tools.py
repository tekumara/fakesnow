from __future__ import annotations

import json
import re
import struct
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, Literal

import snowflake.connector
from sqlglot import exp

import fakesnow.transforms as transforms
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
    # the connector checks the column names before anything is created or written
    columns = [_column(str(c), quote_identifiers) for c in df.columns]
    location = _location(database, schema, table_name, quote_identifiers)
    table = _table(location)
    name = table.sql(dialect="snowflake")
    # connector 5 creates the table to overwrite when it doesn't exist
    creates = auto_create_table or (overwrite and _CONNECTOR_5)
    # overwrite drops and recreates the table, so its schema matches the dataframe, otherwise the connector creates
    # the table IF NOT EXISTS, which leaves one that exists as it is, whatever its columns and the dataframe's dtypes
    replaces = overwrite and auto_create_table
    stage = _location(database, schema, "STAGE", quote_identifiers)
    _check_location(
        conn, table, location, stage, creates=creates, replaces=replaces, appends=not (creates or overwrite)
    )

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

    count = _insert_df(conn, df, table)

    # mocks https://docs.snowflake.com/en/sql-reference/sql/copy-into-table.html#output
    mock_copy_results = [("fakesnow/file0.txt", "LOADED", count, count, 1, 0, None, None, None, None)]

    # return success
    return (True, len(mock_copy_results), count, mock_copy_results)


_CONNECTOR_5 = int(snowflake.connector.__version__.split(".")[0]) >= 5


def _location(database: str | None, schema: str | None, name: str, quote_identifiers: bool) -> str:
    """The table's name as the connector writes it: each part quoted when quote_identifiers, so "Mixed" names
    the table created as "Mixed", not MIXED."""
    if _CONNECTOR_5:
        # connector 5 quotes each part, escaping quotes in it
        parts = [part for part in (database, schema, name) if part is not None]
        return ".".join('"' + part.replace('"', '""') + '"' if quote_identifiers else part for part in parts)

    # connector 4 quotes a part that isn't already quoted, and one with a single quote in it
    def escape(part: str) -> str:
        if quote_identifiers or "'" in part:
            part = part if part.startswith('"') else '"' + part
            part = part if part.endswith('"') else part + '"'
        return part

    return ".".join(escape(part) for part in (database, schema, name) if part)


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


def _table(location: str) -> exp.Table:
    """The table `location` names as Snowflake reads it, where DB..T names DB.PUBLIC.T."""
    table = exp.to_table(location, dialect="snowflake").transform(transforms.upper_case_unquoted_identifiers)
    assert isinstance(table, exp.Table)
    if isinstance(table.args.get("catalog"), exp.Identifier) and isinstance(table.args.get("db"), str):
        # sqlglot leaves the omitted schema as a bare string
        table.set("db", exp.to_identifier("PUBLIC"))
    return table


def _check_location(
    conn: FakeSnowflakeConnection,
    table: exp.Table,
    location: str,
    stage: str,
    *,
    creates: bool,
    replaces: bool,
    appends: bool,
) -> None:
    """Fail as Snowflake does before anything is created, dropped, truncated or written: without a current
    database or schema for an unqualified name, for a name starting with a dot, eg: from an empty database, or for a
    database or schema not named exactly, eg: empty."""
    # the connector first creates a temporary stage where its database and schema arguments name, or where that fails,
    # eg: as the schema doesn't exist, in the current schema, which needs a current database and schema too
    stage_table = _table(stage)
    beside = not stage.startswith(".") and conn.catalog.write_schema_exists(stage_table, conn.database, conn._schema)  # noqa: SLF001
    conn.cursor().check_db_and_schema(
        exp.Insert(this=stage_table if beside else exp.Table(this=stage_table.this)), cmd="CREATE TEMPSTAGE"
    )
    if location.startswith("."):
        raise snowflake.connector.errors.ProgrammingError(
            msg="SQL compilation error:\nsyntax error line 1 at position 0 unexpected '.'.",
            errno=1003,
            sqlstate="42000",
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


def _insert_df(conn: FakeSnowflakeConnection, df: pd.DataFrame, table: exp.Table) -> int:
    import pandas as pd

    # the table the session catalog resolves, eg: a temporary one that shadows a permanent one, checked as an
    # INSERT target, so a table that only exists under another case isn't written
    conn.cursor().check_identifier_case(exp.Insert(this=table))
    target = conn.catalog.write_target_sql(table, conn.database, conn._schema)  # noqa: SLF001
    duck_conn = conn._duck_conn  # noqa: SLF001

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

    escaped_cols = ",".join(_column(str(col), quote_identifiers=True) for col in df.columns.to_list())
    duck_conn.execute(f"INSERT INTO {target}({escaped_cols}) SELECT * FROM df")

    return duck_conn.fetchall()[0][0]
