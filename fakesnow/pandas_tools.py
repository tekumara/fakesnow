from __future__ import annotations

import json
import struct
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any, Literal

import sqlglot
from duckdb import DuckDBPyConnection
from sqlglot import exp

from fakesnow.catalog_store import TEMP_CATALOG, TEMP_SCHEMA
from fakesnow.conn import FakeSnowflakeConnection
from fakesnow.expr import encode_ident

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


def _qualify(name: str, database: str | None, schema: str | None, fmt: Callable[[str], str]) -> str:
    return ".".join(fmt(part) for part in (database, schema, name) if part)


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
    def _sf_ident(ident: str) -> str:
        return f'"{ident}"' if quote_identifiers else ident

    def _duck_ident(ident: str) -> str:
        return f'"{encode_ident(ident)}"' if quote_identifiers else ident.upper()

    name = _qualify(table_name, database, schema, _sf_ident)

    if auto_create_table:
        cols = [
            f"{_sf_ident(str(c))} {sql_type(t, use_logical_type=bool(use_logical_type))}"
            for c, t in df.dtypes.to_dict().items()
        ]

        if overwrite:
            # overwrite drops and recreates the table, so its schema matches the dataframe
            conn.cursor().execute(f"DROP TABLE IF EXISTS {name}")

        conn.cursor().execute(f"CREATE TABLE IF NOT EXISTS {name} ({','.join(cols)})")
    elif overwrite:
        # overwrite truncates the existing table before loading
        conn.cursor().execute(f"TRUNCATE TABLE {name}")

    duck_target = _qualify(table_name, database, schema, _duck_ident)
    # as in Snowflake, a temporary table shadows a permanent one of the same name. Names that aren't non-empty strings,
    # and a database without a schema, drop out of or change the qualified name, so those are left to DuckDB as given.
    if (
        table_name is not None
        and all(isinstance(part, str) and part for part in (table_name, database, schema) if part is not None)
        and (schema or database is None)
    ):
        duck_target = _temporary_table(conn, duck_target) or duck_target
    count = _insert_df(conn._duck_conn, df, duck_target, _duck_ident)  # noqa: SLF001

    # mocks https://docs.snowflake.com/en/sql-reference/sql/copy-into-table.html#output
    mock_copy_results = [("fakesnow/file0.txt", "LOADED", count, count, 1, 0, None, None, None, None)]

    # return success
    return (True, len(mock_copy_results), count, mock_copy_results)


def _temporary_table(conn: FakeSnowflakeConnection, duck_target: str) -> str | None:
    """The DuckDB name of the temporary table at exactly the database, schema and table duck_target names, if any."""
    try:
        table = sqlglot.parse_one(duck_target, into=exp.Table, dialect="duckdb")
    except (sqlglot.ParseError, sqlglot.TokenError):
        return None
    args = {key: value for key, value in table.args.items() if value is not None and value != []}
    # DuckDB reads only a plain name of non-empty parts, with no clause such as AT (...), as parsed here, and only if it
    # reads back unchanged
    if (
        table.sql(dialect="duckdb") != duck_target
        or not args.keys() <= {"catalog", "db", "this"}
        or not all(isinstance(part, exp.Identifier) and part.name for part in args.values())
    ):
        return None
    database, schema, name = (
        (part.name if part.quoted else part.name.upper()) if (part := args.get(key)) else None
        for key in ("catalog", "db", "this")
    )
    database = database or conn._database  # noqa: SLF001
    schema = schema or conn._logical_schema  # noqa: SLF001
    if (
        database
        and schema
        and name
        and (temp := conn.catalog.resolve_qualified(database, schema, name))
        and temp.kind == "TABLE"
    ):
        return f"{TEMP_CATALOG}.{TEMP_SCHEMA}.{temp.physical_name}"
    return None


def _insert_df(
    duck_conn: DuckDBPyConnection,
    df: pd.DataFrame,
    table_name: str,
    fmt_ident: Callable[[str], str],
) -> int:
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

    escaped_cols = ",".join(fmt_ident(str(col)) for col in df.columns.to_list())
    duck_conn.execute(f"INSERT INTO {table_name}({escaped_cols}) SELECT * FROM df")

    return duck_conn.fetchall()[0][0]
