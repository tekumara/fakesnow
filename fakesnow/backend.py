"""DuckDB execution backend: connection management, PUA identifier encoding, macros, and error translation."""

from __future__ import annotations

import os
import re
import sys
import threading
from collections.abc import Generator, Sequence
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Any, cast

import duckdb
import pyarrow as pa
import snowflake.connector.errors
from duckdb import DuckDBPyConnection, DuckDBPyRelation
from sqlglot import Expr, exp

from fakesnow.types import Column, SnowflakeType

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


def ident_logical(node: Expr | None) -> str | None:
    """Return the logical Snowflake name of an Identifier node (case-folded if unquoted)."""
    if not isinstance(node, exp.Identifier):
        return None
    return node.name if node.quoted else node.name.upper()


def raw_identifier(name: str, *, quoted: bool | None = None) -> exp.Identifier:
    """Build a DuckDB Identifier emitted without PUA encoding (e.g. external Parquet columns)."""
    ident = exp.to_identifier(name, quoted=quoted)
    ident.meta["raw"] = True
    return ident


def log_sql(sql: str, params: Sequence[Any] | dict[Any, Any] | None = None) -> None:
    """Log executed DuckDB SQL with PUA identifiers decoded when FAKESNOW_DEBUG is set."""
    if (fs_debug := os.environ.get("FAKESNOW_DEBUG")) and fs_debug != "snowflake":
        decoded = decode_ident(sql)
        print(f"{decoded};{params=}" if params else f"{decoded};", file=sys.stderr)


# Internal DuckDB SQL macros registered in _fs_global.main on instance startup.
_MACROS_SQL = f"""
CREATE OR REPLACE MACRO _fs_global.main._fs_date_trunc(part, input DATE) AS CAST(date_trunc(part, input) AS DATE),
    (part, input) AS date_trunc(part, input);

CREATE OR REPLACE MACRO _fs_global.main._fs_flatten(input, path := '', json_path := '$', is_outer := false) AS TABLE
    WITH src AS (
        SELECT j, j -> json_path AS t, json_type(j, json_path) AS jt
        FROM (SELECT TO_JSON(input) AS j)
    )
    SELECT
        hash(j)::UBIGINT AS SEQ,
        CASE WHEN jt = 'OBJECT' THEN e.key END AS KEY,
        CASE
            WHEN e.key IS NULL THEN CASE WHEN jt IN ('OBJECT', 'ARRAY') THEN path END
            WHEN jt = 'ARRAY' THEN path || '[' || e.key || ']'
            WHEN regexp_matches(e.key, '^[\\p{{L}}_][\\p{{L}}\\p{{N}}_]*$')
            THEN concat_ws('.', NULLIF(path, ''), e.key)
            ELSE path || '[''' || replace(
                replace(replace(e.key, '\\', '\\\\'), '''', '\\'''), chr(10), '\\n'
            ) || ''']'
        END AS PATH,
        CASE WHEN jt = 'ARRAY' THEN e.key::BIGINT END AS INDEX,
        e.value AS VALUE,
        CASE WHEN jt IN ('OBJECT', 'ARRAY') THEN t END AS THIS
    FROM src
    LEFT JOIN json_each(j, json_path) e ON jt IN ('OBJECT', 'ARRAY')
    WHERE e.key IS NOT NULL OR is_outer
    ORDER BY e.id;

CREATE OR REPLACE MACRO _fs_global.main._fs_haversine(lat1, lon1, lat2, lon2) AS (
    2 * 6371 * ASIN(SQRT(
        POWER(SIN(RADIANS(lat2 - lat1) / 2), 2) +
        COS(RADIANS(lat1)) * COS(RADIANS(lat2)) * POWER(SIN(RADIANS(lon2 - lon1) / 2), 2)
    ))
);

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

-- Snowflake implicitly casts VARCHAR and VARIANT arguments in numeric aggregates (SUM, AVG, etc.).
-- Overload on VARCHAR so numeric inputs (including DECIMAL) keep their exact type and precision.
-- DuckDB binds JSON/VARIANT to the VARCHAR overload as JSON text (e.g. '"123"' or 'true'),
-- so fall back to TRY_CAST(TRY_CAST(input AS JSON) AS DOUBLE) when direct casting fails.
CREATE OR REPLACE MACRO _fs_global.main._fs_to_numeric(input VARCHAR) AS
    COALESCE(TRY_CAST(input AS DOUBLE), TRY_CAST(TRY_CAST(input AS JSON) AS DOUBLE)),
    (input) AS input;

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

CREATE OR REPLACE MACRO _fs_global.main._fs_convert_timezone(zone, ts) AS (
    CASE
        WHEN timezone(zone, CAST(ts AS TIMESTAMPTZ)) IS NOT NULL
            THEN CAST(ts AS TIMESTAMPTZ)
    END
);

CREATE OR REPLACE MACRO _fs_global.main._fs_epoch_to_timestamptz(n) AS (
    CASE
        WHEN n > -31536000000 AND n < 31536000000 THEN to_timestamp(n)
        WHEN n > -31536000000000 AND n < 31536000000000
            THEN to_timestamp(n // 1000) + to_microseconds((n % 1000) * 1000)
        WHEN n > -31536000000000000 AND n < 31536000000000000
            THEN to_timestamp(n // 1000000) + to_microseconds(n % 1000000)
        ELSE to_timestamp(n // 1000000000) + to_microseconds((n % 1000000000) // 1000)
    END
);

CREATE OR REPLACE MACRO _fs_global.main._fs_str_to_timestamptz(val) AS (
    CASE
        WHEN regexp_matches(trim(val), '^[+-]?[0-9]+$')
            THEN _fs_global.main._fs_epoch_to_timestamptz(CAST(trim(val) AS BIGINT))
        ELSE CAST(val AS TIMESTAMPTZ)
    END
);

CREATE OR REPLACE MACRO _fs_global.main._fs_to_timestamptz(val JSON, scale) AS (
    CASE
        WHEN json_type(val) = 'VARCHAR' THEN _fs_global.main._fs_str_to_timestamptz(val->>'$')
        WHEN json_type(val) IN ('UBIGINT', 'BIGINT', 'DOUBLE')
            THEN to_timestamp(CAST(val AS DOUBLE) / power(10, scale))
        WHEN json_type(val) = 'NULL' THEN NULL::TIMESTAMPTZ
        ELSE CAST(val::VARCHAR AS TIMESTAMPTZ)
    END
),
(val VARCHAR, scale) AS (
    _fs_global.main._fs_str_to_timestamptz(val)
),
(val, scale) AS (
    CASE
        WHEN try_cast(val AS DOUBLE) IS NOT NULL
            THEN to_timestamp(val::DOUBLE / power(10, scale))
        ELSE CAST(val AS TIMESTAMPTZ)
    END
);

CREATE OR REPLACE MACRO _fs_global.main._fs_try_to_timestamptz(val) AS (
    CASE
        WHEN regexp_matches(trim(val::VARCHAR), '^[+-]?[0-9]+$')
            THEN _fs_global.main._fs_epoch_to_timestamptz(try_cast(trim(val::VARCHAR) AS BIGINT))
        ELSE COALESCE(
            TRY_CAST(val AS TIMESTAMPTZ),
            TRY_CAST(regexp_replace(val::VARCHAR, ' ([+-]\\d\\d:\\d\\d)$', '\\1') AS TIMESTAMPTZ)
        )
    END
);

CREATE OR REPLACE MACRO _fs_global.main._fs_tz_offset(ts, zone, sep) AS (
    SELECT CASE
        WHEN m = 0 THEN 'Z'
        ELSE printf('%s%02d%s%02d', CASE WHEN m < 0 THEN '-' ELSE '+' END, abs(m) // 60, sep, abs(m) % 60)
    END
    FROM (SELECT date_diff('minute', timezone('UTC', ts), timezone(zone, ts)) AS m)
);
"""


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
    for i, field in enumerate(table.schema):
        # Preserve int64 physical representation for scale-0 fixed-point columns that fit.
        if pa.types.is_decimal(field.type) and field.type.scale == 0:
            with suppress(pa.ArrowInvalid):
                column = table.column(i).cast(pa.int64())
                table = table.set_column(i, field.with_type(column.type), column)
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
        if is_use_op:
            errno, sqlstate = 2043, "02000"
        elif "Sequence with name" in msg and not isinstance(transformed, (exp.Drop, exp.Alter)):
            errno, sqlstate = 904, "42000"
        else:
            errno, sqlstate = 2003, "42S02"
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

    if isinstance(error, duckdb.NotImplementedException):
        msg = decode_ident(cast(str, error.args[0]).split("\n")[0])
        if match := re.search(r"Unknown TimeZone '(.+)'!", msg):
            return snowflake.connector.errors.ProgrammingError(
                msg=f"Unknown timezone: '{match.group(1)}'", errno=100094, sqlstate="22000"
            )

    return None


@contextmanager
def translate_errors(*, transformed: Expr | None = None, is_use_op: bool = False) -> Generator[None]:
    """Translate DuckDB exceptions raised inside the block into Snowflake connector exceptions."""
    try:
        yield
    except Exception as exc:
        if translated := translate_duckdb_error(exc, transformed=transformed, is_use_op=is_use_op):
            raise translated from exc
        raise


def _duck_schema_name(logical_schema: str) -> str:
    return "_FS_INFORMATION_SCHEMA" if logical_schema == "INFORMATION_SCHEMA" else encode_ident(logical_schema)


class DuckDBInstance:
    """Owns the shared root DuckDB connection, global metadata database, and internal macros."""

    def __init__(self, init_sql: Sequence[str] = ()) -> None:
        self.lock = threading.Lock()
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
        self.conn.execute(_MACROS_SQL)
        self.conn.execute("SET GLOBAL TimeZone = 'UTC'")

    def open_session(self) -> DuckDBSession:
        return DuckDBSession(self.conn.cursor())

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
        with translate_errors(transformed=transformed, is_use_op=is_use_op):
            relation = self.raw.sql(sql, params=params)
            return None if relation is None else materialize_relation(relation)

    def describe_column_names(
        self,
        sql: str,
        params: Sequence[Any] | dict[Any, Any] | None = None,
        *,
        transformed: Expr | None = None,
    ) -> list[str]:
        """Execute a DESCRIBE query and return decoded logical column names."""
        mat = self.execute_relation(sql, params, transformed=transformed)
        assert mat is not None
        table, _ = mat
        return [decode_ident(str(col)) for col in table.column(0).to_pylist()]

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
        with translate_errors():
            self.raw.execute(f"ATTACH DATABASE '{db_file}' AS \"{enc_db}\"")

    def create_schema(self, logical_db: str, logical_schema: str) -> None:
        enc_db = encode_ident(logical_db)
        enc_schema = _duck_schema_name(logical_schema)
        self.raw.execute(f'CREATE SCHEMA "{enc_db}"."{enc_schema}"')

    def set_schema(self, logical_db: str, logical_schema: str | None) -> None:
        enc_db = encode_ident(logical_db)
        duck_schema = _duck_schema_name(logical_schema) if logical_schema else "main"
        target = f'"{enc_db.replace(chr(34), chr(34) * 2)}"."{duck_schema.replace(chr(34), chr(34) * 2)}"'.replace(
            "'", "''"
        )
        with translate_errors(is_use_op=True):
            self.raw.execute(f"SET schema='{target}'")
