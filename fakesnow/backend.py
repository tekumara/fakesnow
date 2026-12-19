"""DuckDB execution backend: connection management, PUA identifier encoding, macros, and error translation."""

from __future__ import annotations

import os
import sys
import threading
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import duckdb
import pyarrow as pa
import snowflake.connector.errors
from duckdb import DuckDBPyConnection, DuckDBPyRelation
from sqlglot import Expr, exp

from fakesnow.types import Column, SnowflakeType

if TYPE_CHECKING:
    import pandas as pd

GLOBAL_DATABASE_NAME = "_fs_global"

# Plane-16 Private Use Area encoding for ASCII lowercase letters in quoted identifiers.
# DuckDB matches identifiers case-insensitively on ASCII a-z, so encoding lowercase letters
# in quoted identifiers preserves Snowflake's case-sensitive matching inside DuckDB's binder.
_PUA_OFFSET = 0x100000
_ASCII_LOWER = "abcdefghijklmnopqrstuvwxyz"
_PUA_LOWER = "".join(chr(_PUA_OFFSET + ord(c)) for c in _ASCII_LOWER)
_ENCODE_MAP = str.maketrans(_ASCII_LOWER, _PUA_LOWER)
_DECODE_MAP = str.maketrans(_PUA_LOWER, _ASCII_LOWER)


def encode_ident(name: str) -> str:
    """Encode ASCII lowercase letters to Plane-16 PUA so DuckDB matches them case-sensitively."""
    return name.translate(_ENCODE_MAP)


def decode_ident(name: str) -> str:
    """Decode Plane-16 PUA lowercase letters back to ASCII."""
    return name.translate(_DECODE_MAP)


def sql_decode(sql_expr: str) -> str:
    """Return a DuckDB SQL expression that decodes PUA-encoded identifiers."""
    return f"translate({sql_expr}, '{_PUA_LOWER}', '{_ASCII_LOWER}')"


def log_sql(sql: str, params: Sequence[Any] | dict[Any, Any] | None = None) -> None:
    """Log executed DuckDB SQL with PUA identifiers decoded when FAKESNOW_DEBUG is set."""
    if (fs_debug := os.environ.get("FAKESNOW_DEBUG")) and fs_debug != "snowflake":
        decoded = decode_ident(sql)
        print(f"{decoded};{params=}" if params else f"{decoded};", file=sys.stderr)


# Internal DuckDB SQL macros registered in _fs_global.main on instance startup.

_FS_FLATTEN = """
CREATE OR REPLACE MACRO _fs_global.main._fs_flatten(input) AS TABLE
    SELECT
        hash(TO_JSON(input))::UBIGINT AS SEQ,
        e.k AS KEY,
        COALESCE(e.k, '[' || (row_number() OVER () - 1) || ']') AS PATH,
        CASE WHEN e.k IS NOT NULL THEN NULL ELSE (row_number() OVER () - 1)::BIGINT END AS INDEX,
        e.v AS VALUE,
        TO_JSON(input) AS THIS
    FROM (
        SELECT UNNEST(
            CASE WHEN json_type(TO_JSON(input)) = 'OBJECT'
                 THEN list_transform(
                    json_keys(TO_JSON(input)),
                    lambda x: struct_pack(k := x, v := CAST(TO_JSON(input) -> x AS JSON))
                 )
                 ELSE list_transform(
                    CAST(TO_JSON(input) AS JSON[]),
                    lambda x: struct_pack(k := NULL::VARCHAR, v := x)
                 )
            END, recursive := true
        )
    ) AS e(k, v);
"""

_FS_OBJECT_CONSTRUCT = """
CREATE OR REPLACE MACRO _fs_global.main._fs_object_construct(keys, vals, keep_nulls) AS (
    to_json(
        map_from_entries(
            list_filter(
                list_zip(keys, vals),
                lambda x: x[1] IS NOT NULL AND (keep_nulls OR x[2] IS NOT NULL)
            )
        )
    )
);
"""

_FS_OBJECT_CONSTRUCT_STAR = f"""
CREATE OR REPLACE MACRO _fs_global.main._fs_object_construct_star(row_value) AS (
    SELECT COALESCE(json_group_object({sql_decode("key")}, value::JSON), '{{}}'::JSON)
    FROM (
        UNPIVOT (
            SELECT TO_JSON(COLUMNS(*))
            FROM (SELECT UNNEST(row_value))
        ) ON COLUMNS(*)::VARCHAR
        INTO NAME key VALUE value
    )
);
"""

_FS_TO_TIMESTAMP = """
CREATE OR REPLACE MACRO _fs_global.main._fs_to_timestamp(val, scale) AS (
    CASE
        WHEN try_cast(val AS BIGINT) IS NOT NULL
            THEN
                CASE
                    WHEN scale = 0 THEN cast(to_timestamp(val::BIGINT) as TIMESTAMP)
                    WHEN scale = 3 THEN cast(to_timestamp(val::BIGINT / 1000) as TIMESTAMP)
                    WHEN scale = 6 THEN cast(to_timestamp(val::BIGINT / 1000000) as TIMESTAMP)
                    WHEN scale = 9 THEN cast(to_timestamp(val::BIGINT / 1000000000) as TIMESTAMP)
                    ELSE NULL
                END
        ELSE CAST(val AS TIMESTAMP)
    END
);
"""

_FS_TZ_OFFSET = """
CREATE OR REPLACE MACRO _fs_global.main._fs_tz_offset(ts, zone, sep) AS (
    SELECT CASE
        WHEN m = 0 THEN 'Z'
        ELSE printf('%s%02d%s%02d', CASE WHEN m < 0 THEN '-' ELSE '+' END, abs(m) // 60, sep, abs(m) % 60)
    END
    FROM (SELECT date_diff('minute', timezone('UTC', ts), timezone(zone, ts)) AS m)
);
"""

_FS_HAVERSINE = """
CREATE OR REPLACE MACRO _fs_global.main._fs_haversine(lat1, lon1, lat2, lon2) AS (
    2 * 6371 * ASIN(SQRT(
        POWER(SIN(RADIANS(lat2 - lat1) / 2), 2) +
        COS(RADIANS(lat1)) * COS(RADIANS(lat2)) * POWER(SIN(RADIANS(lon2 - lon1) / 2), 2)
    ))
);
"""

_FS_DATE_TRUNC = """
CREATE OR REPLACE MACRO _fs_global.main._fs_date_trunc(part, input DATE) AS CAST(date_trunc(part, input) AS DATE),
    (part, input) AS date_trunc(part, input);
"""

# Snowflake implicitly casts VARCHAR and VARIANT arguments in numeric aggregates (SUM, AVG, etc.).
# Overload on VARCHAR so numeric inputs (including DECIMAL) keep their exact type and precision.
# DuckDB binds JSON/VARIANT to the VARCHAR overload as JSON text (e.g. '"123"' or 'true'),
# so fall back to TRY_CAST(TRY_CAST(input AS JSON) AS DOUBLE) when direct casting fails.
_FS_TO_NUMERIC = """
CREATE OR REPLACE MACRO _fs_global.main._fs_to_numeric(input VARCHAR) AS
    COALESCE(TRY_CAST(input AS DOUBLE), TRY_CAST(TRY_CAST(input AS JSON) AS DOUBLE)),
    (input) AS input;
"""


def macros_creation_sql() -> str:
    return "\n".join(
        [
            _FS_DATE_TRUNC,
            _FS_FLATTEN,
            _FS_HAVERSINE,
            _FS_OBJECT_CONSTRUCT,
            _FS_OBJECT_CONSTRUCT_STAR,
            _FS_TO_NUMERIC,
            _FS_TO_TIMESTAMP,
            _FS_TZ_OFFSET,
        ]
    )


def materialize_relation(relation: DuckDBPyRelation) -> tuple[pa.Table, tuple[Column, ...]]:
    """Materialize a DuckDB relation into an Arrow table and canonical Snowflake Columns."""
    decoded_names = [decode_ident(col) for col in relation.columns]
    columns = tuple(
        Column(name, SnowflakeType.from_duckdb(str(type_)))
        for name, type_ in zip(decoded_names, relation.types, strict=True)
    )
    table = relation.to_arrow_table()
    if decoded_names != table.column_names:
        table = table.rename_columns(decoded_names)
    return table, columns


def describe_rows_to_columns(describe_results: Sequence[Any]) -> tuple[Column, ...]:
    """Convert DuckDB DESCRIBE output rows into canonical Columns."""
    return tuple(
        Column(decode_ident(name), SnowflakeType.from_duckdb(type_))
        for name, type_, _null, _key, _default, _extra in describe_results
    )


def translate_duckdb_error(
    error: Exception,
    *,
    transformed: Expr | None = None,
    is_use_op: bool = False,
) -> snowflake.connector.errors.DatabaseError | None:
    """Translate a DuckDB exception into a Snowflake connector exception, or None to re-raise."""
    if isinstance(error, duckdb.BinderException):
        msg = decode_ident(error.args[0])
        if "Duplicate struct entry name" in msg or "Duplicate named argument" in msg:
            errno, sqlstate = 100103, "22000"
        elif "duplicate alias" in msg:
            errno, sqlstate = 2027, "42601"
        elif (
            ("Referenced column" in msg and "not found" in msg)
            or "does not have a column with name" in msg
            or "Referenced update column" in msg
        ):
            errno, sqlstate = 904, "42000"
        elif "Referenced table" in msg and "not found" in msg:
            has_qualified_star = transformed is not None and any(
                isinstance(c.this, exp.Star) and c.table for c in transformed.find_all(exp.Column)
            )
            errno, sqlstate = (2001, "02000") if has_qualified_star else (904, "42000")
        elif "does not exist on left side of join" in msg or "does not exist on right side of join" in msg:
            errno, sqlstate = 2004, "42601"
        else:
            errno, sqlstate = 2043, "02000"
        return snowflake.connector.errors.ProgrammingError(msg=msg, errno=errno, sqlstate=sqlstate)

    if isinstance(error, duckdb.ResourceInUseException):
        return snowflake.connector.errors.ProgrammingError(
            msg=decode_ident(error.args[0]), errno=2002, sqlstate="42710"
        )

    if isinstance(error, duckdb.CatalogException):
        msg = decode_ident(cast(str, error.args[0]).split("\n")[0])
        errno, sqlstate = (2043, "02000") if is_use_op else (2003, "42S02")
        return snowflake.connector.errors.ProgrammingError(msg=msg, errno=errno, sqlstate=sqlstate)

    if isinstance(error, duckdb.ConnectionException):
        return snowflake.connector.errors.DatabaseError(msg=error.args[0], errno=250002, sqlstate="08003")

    if isinstance(error, duckdb.ParserException):
        return snowflake.connector.errors.ProgrammingError(
            msg=decode_ident(error.args[0]), errno=1003, sqlstate="42000"
        )

    if isinstance(error, duckdb.ConversionException):
        msg = decode_ident(cast(str, error.args[0]).split("\n")[0])
        return snowflake.connector.errors.ProgrammingError(msg=msg, errno=100035, sqlstate="22007")

    if isinstance(error, duckdb.ConstraintException):
        msg = decode_ident(cast(str, error.args[0]).split("\n")[0])
        if "NOT NULL constraint failed" in msg:
            return snowflake.connector.errors.IntegrityError(msg=msg, errno=100072, sqlstate="22000")
        if "violates primary key constraint" in msg:
            errno = 200001
        elif "violates unique constraint" in msg:
            errno = 200006
        else:
            errno = 100000
        return snowflake.connector.errors.ProgrammingError(msg=msg, errno=errno, sqlstate="22000")

    if isinstance(error, duckdb.InvalidInputException):
        message = decode_ident(str(error))
        if "Values were not provided for the following parameters:" in message:
            return snowflake.connector.errors.ProgrammingError(msg=message, errno=2049, sqlstate="42601")
        if "Map keys must be unique." in message:
            return snowflake.connector.errors.ProgrammingError(msg=message, errno=100103, sqlstate="22000")

    return None


def _duck_schema_name(logical_schema: str) -> str:
    return "_FS_INFORMATION_SCHEMA" if logical_schema == "INFORMATION_SCHEMA" else encode_ident(logical_schema)


class DuckDBInstance:
    """Owns the shared root DuckDB connection, global metadata database, and internal macros."""

    def __init__(self, init_sql: Sequence[str] = ()) -> None:
        self._lock = threading.Lock()
        self.conn = duckdb.connect(
            database=":memory:",
            config={
                # Snowflake keeps a transaction active when a statement in it fails.
                "default_transaction_invalidation_policy": "SYNTACTIC_ERRORS_DO_NOT_INVALIDATE",
            },
        )
        self.conn.execute(f"ATTACH IF NOT EXISTS ':memory:' AS {GLOBAL_DATABASE_NAME}")
        for sql in init_sql:
            self.conn.execute(sql)
        self.conn.execute(macros_creation_sql())
        self.conn.execute("SET GLOBAL TimeZone = 'UTC'")

    def open_session(self) -> DuckDBSession:
        return DuckDBSession(self.conn.cursor())

    @property
    def lock(self) -> threading.Lock:
        return self._lock

    def close(self) -> None:
        self.conn.close()


class DuckDBSession:
    """Per-session DuckDB cursor wrapper hiding encoding, Arrow materialization, and error translation."""

    def __init__(self, conn: DuckDBPyConnection) -> None:
        self.raw = conn

    def execute_relation(
        self,
        sql: str,
        params: Sequence[Any] | dict[Any, Any] | None = None,
        *,
        transformed: Expr | None = None,
        is_use_op: bool = False,
    ) -> tuple[pa.Table, tuple[Column, ...]] | None:
        """Execute SQL, returning materialized Arrow + Columns, or None for no-result statements."""
        log_sql(sql, params)
        try:
            relation = self.raw.sql(sql, params=params)
            if relation is None:
                return None
            return materialize_relation(relation)
        except Exception as exc:
            if translated := translate_duckdb_error(exc, transformed=transformed, is_use_op=is_use_op):
                raise translated from exc
            raise

    def execute_raw(self, sql: str, params: Sequence[Any] | None = None) -> list[tuple[Any, ...]]:
        return self.raw.execute(sql, params).fetchall() if params is not None else self.raw.execute(sql).fetchall()

    def has_database(self, logical_db: str) -> bool:
        enc_db = encode_ident(logical_db)
        return bool(
            self.raw.execute(
                "SELECT 1 FROM information_schema.schemata WHERE upper(catalog_name) = upper(?) LIMIT 1",
                [enc_db],
            ).fetchone()
        )

    def has_schema(self, logical_db: str, logical_schema: str, *, exclude_main: bool = False) -> bool:
        enc_db = encode_ident(logical_db)
        enc_schema = _duck_schema_name(logical_schema)
        extra = " AND schema_name != 'main'" if exclude_main else ""
        return bool(
            self.raw.execute(
                f"SELECT 1 FROM information_schema.schemata "
                f"WHERE upper(catalog_name) = upper(?) AND upper(schema_name) = upper(?){extra} LIMIT 1",
                [enc_db, enc_schema],
            ).fetchone()
        )

    def has_exact_schema(self, logical_db: str, raw_schema: str) -> bool:
        enc_db = encode_ident(logical_db)
        return bool(
            self.raw.execute(
                "SELECT 1 FROM information_schema.schemata WHERE catalog_name = ? AND schema_name = ? LIMIT 1",
                [enc_db, raw_schema],
            ).fetchone()
        )

    def attach_database(self, logical_db: str, *, db_path: Path | None = None) -> None:
        enc_db = encode_ident(logical_db)
        db_file = f"{db_path / enc_db}.db" if db_path else ":memory:"
        self.raw.execute(f"ATTACH DATABASE '{db_file}' AS \"{enc_db}\"")

    def create_schema(self, logical_db: str, logical_schema: str) -> None:
        enc_db = encode_ident(logical_db)
        enc_schema = _duck_schema_name(logical_schema)
        self.raw.execute(f'CREATE SCHEMA "{enc_db}"."{enc_schema}"')

    def set_schema(self, logical_db: str, logical_schema: str | None) -> None:
        enc_db = encode_ident(logical_db)
        duck_schema = _duck_schema_name(logical_schema) if logical_schema else "main"
        self.raw.execute(f"SET schema='{enc_db}.{duck_schema}'")

    def begin(self) -> None:
        self.raw.begin()

    def commit(self) -> None:
        self.raw.commit()

    def rollback(self) -> None:
        self.raw.rollback()

    def interrupt(self) -> None:
        self.raw.interrupt()

    def register_df(self, name: str, data: pd.DataFrame | pa.Table) -> None:
        self.raw.register(name, data)

    def unregister_df(self, name: str) -> None:
        self.raw.unregister(name)

    def close(self) -> None:
        self.raw.close()
