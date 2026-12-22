"""DuckDB-backed persistence and catalog queries for tables, stages, file formats, and users."""

from __future__ import annotations

import contextlib
import datetime
import json
import threading
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal, NamedTuple, cast

import duckdb
import snowflake.connector.errors
import sqlglot
from duckdb import DuckDBPyConnection
from sqlglot import exp

from fakesnow.backend import decode_ident, encode_ident, ident_logical, sql_decode
from fakesnow.catalog.views import column_catalog_projection_sql, global_columns_ext_view_sql, tables_projection_sql
from fakesnow.dialect import FakesnowDuckDB
from fakesnow.storage import StageStorage, is_table_stage
from fakesnow.types import EMPTY_COLUMN_META, ERASABLE_DUCKDB_TYPES, ColumnMeta, TypeKind, normalize_ident

TEMP_CATALOG = "temp"
TEMP_SCHEMA = "main"
TEMP_TABLE_PREFIX = "_fs_temp_tbl_"
TEMP_CATALOG_TABLE = "_fs_temp_tables"
TEMP_COLUMNS_EXT_TABLE = "_fs_temp_columns_ext"
TEMP_CONSTRAINTS_TABLE = "_fs_temp_constraints"
TEMP_LOAD_HISTORY_TABLE = "_fs_temp_load_history"
TEMP_INFO_TABLES_VIEW = "_fs_temp_info_tables"
TEMP_COLUMN_CATALOG_VIEW = "_fs_temp_column_catalog"
TEMP_INFO_COLUMNS_VIEW = "_fs_temp_info_columns"
TEMP_INFO_LOAD_HISTORY_VIEW = "_fs_temp_info_load_history"

# Defaults for the CSV format options handle_csv (fakesnow/copy_into.py) understands.
CSV_DEFAULT_OPTIONS: dict[str, Any] = {
    "FIELD_DELIMITER": ",",
    "SKIP_HEADER": 0,
    # Snowflake's real default is \, but DuckDB can't replicate escaping unenclosed
    # fields, so handle_csv only accepts NONE. Report the value fakesnow honors.
    "ESCAPE_UNENCLOSED_FIELD": "NONE",
    "FIELD_OPTIONALLY_ENCLOSED_BY": "NONE",
    "NULL_IF": ["\\N"],
    "COMPRESSION": "AUTO",
    "EMPTY_FIELD_AS_NULL": True,
}

LogicalName = tuple[str, str, str]
RelationKind = Literal["TABLE", "VIEW"]

# The session's temporary relations in DuckDB: its temporary tables, and its temporary views, which are kept
# in the same temp catalog (a temporary view can't be named in another catalog either).
_TEMP_RELATIONS = """(
    SELECT table_name, temporary, 'TABLE' AS kind FROM duckdb_tables()
    UNION ALL
    SELECT view_name AS table_name, temporary, 'VIEW' AS kind FROM duckdb_views()
)"""

_SQL_SELECT_LIVE_TEMP_RELATIONS = f"""
SELECT r.database_name, r.schema_name, r.table_name, r.temp_id, r.physical_name, r.owner_schema_oid, t.kind
FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CATALOG_TABLE} r
JOIN {_TEMP_RELATIONS} t
  ON t.temporary AND t.table_name = r.physical_name
JOIN duckdb_schemas() s
  ON s.oid = r.owner_schema_oid
"""

_SQL_INIT_TEMP_CATALOG = f"""
CREATE TEMPORARY TABLE IF NOT EXISTS {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CATALOG_TABLE} (
    temp_id VARCHAR PRIMARY KEY,
    physical_name VARCHAR NOT NULL UNIQUE,
    database_name VARCHAR NOT NULL,
    schema_name VARCHAR NOT NULL,
    table_name VARCHAR NOT NULL,
    owner_schema_oid BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    last_altered TIMESTAMPTZ NOT NULL
);

CREATE TEMPORARY TABLE IF NOT EXISTS {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_COLUMNS_EXT_TABLE} (
    temp_id VARCHAR NOT NULL,
    column_name VARCHAR NOT NULL,
    data_type VARCHAR,
    length INTEGER,
    scale INTEGER,
    is_fixed BOOLEAN,
    PRIMARY KEY (temp_id, column_name)
);

CREATE TEMPORARY TABLE IF NOT EXISTS {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CONSTRAINTS_TABLE} (
    temp_id VARCHAR NOT NULL,
    constraint_type VARCHAR NOT NULL,
    constraint_column_names VARCHAR[] NOT NULL,
    constraint_name VARCHAR
);

CREATE TEMPORARY TABLE IF NOT EXISTS {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_LOAD_HISTORY_TABLE} (
    temp_id VARCHAR NOT NULL,
    file_name VARCHAR NOT NULL,
    last_load_time TIMESTAMPTZ NOT NULL,
    status VARCHAR NOT NULL,
    row_count INTEGER,
    row_parsed INTEGER,
    first_error_message VARCHAR,
    first_error_line_number INTEGER,
    first_error_character_position INTEGER,
    first_error_col_name VARCHAR,
    error_count INTEGER,
    error_limit INTEGER
);

CREATE OR REPLACE TEMPORARY VIEW {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_INFO_TABLES_VIEW} AS
SELECT
{
    tables_projection_sql(
        table_catalog="r.database_name",
        table_schema="r.schema_name",
        table_name="r.table_name",
        table_type="'LOCAL TEMPORARY'",
        row_count="t.estimated_size",
        created="r.created_at",
        last_altered="r.last_altered",
        comment="t.comment",
        is_temporary="'YES'",
    )
}
FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CATALOG_TABLE} r
JOIN duckdb_tables() t
  ON t.temporary AND t.table_name = r.physical_name
JOIN duckdb_schemas() s
  ON s.oid = r.owner_schema_oid;

CREATE OR REPLACE TEMPORARY VIEW {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_COLUMN_CATALOG_VIEW} AS
SELECT
{
    column_catalog_projection_sql(
        table_catalog="r.database_name",
        table_schema="r.schema_name",
        table_name="r.table_name",
    )
}
FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CATALOG_TABLE} r
JOIN duckdb_schemas() s
  ON s.oid = r.owner_schema_oid
JOIN system.information_schema.columns columns
  ON columns.table_catalog = '{TEMP_CATALOG}'
 AND columns.table_schema = '{TEMP_SCHEMA}'
 AND columns.table_name = r.physical_name
LEFT JOIN {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_COLUMNS_EXT_TABLE} ext
  ON ext.temp_id = r.temp_id
 AND ext.column_name = columns.column_name
LEFT JOIN duckdb_columns() ddb_columns
  ON ddb_columns.database_name = '{TEMP_CATALOG}'
 AND ddb_columns.schema_name = '{TEMP_SCHEMA}'
 AND ddb_columns.table_name = r.physical_name
 AND ddb_columns.column_name = columns.column_name;

CREATE OR REPLACE TEMPORARY VIEW {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_INFO_COLUMNS_VIEW} AS
SELECT * EXCLUDE (_FS_LENGTH, _FS_IS_FIXED) FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_COLUMN_CATALOG_VIEW};

CREATE OR REPLACE TEMPORARY VIEW {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_INFO_LOAD_HISTORY_VIEW} AS
SELECT
    {sql_decode("r.database_name")} AS DATABASE_NAME,
    {sql_decode("r.schema_name")} AS SCHEMA_NAME,
    lh.file_name AS FILE_NAME,
    {sql_decode("r.table_name")} AS TABLE_NAME,
    lh.last_load_time AS LAST_LOAD_TIME,
    lh.status AS STATUS,
    lh.row_count AS ROW_COUNT,
    lh.row_parsed AS ROW_PARSED,
    lh.first_error_message AS FIRST_ERROR_MESSAGE,
    lh.first_error_line_number AS FIRST_ERROR_LINE_NUMBER,
    lh.first_error_character_position AS FIRST_ERROR_CHARACTER_POSITION,
    lh.first_error_col_name AS FIRST_ERROR_COL_NAME,
    lh.error_count AS ERROR_COUNT,
    lh.error_limit AS ERROR_LIMIT
FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_LOAD_HISTORY_TABLE} lh
JOIN {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CATALOG_TABLE} r
  ON r.temp_id = lh.temp_id
JOIN duckdb_tables() t
  ON t.temporary AND t.table_name = r.physical_name
JOIN duckdb_schemas() s
  ON s.oid = r.owner_schema_oid;
"""


class DeclaredConstraint(NamedTuple):
    """A constraint declared on a table, which Snowflake records but does not enforce."""

    constraint_type: Literal["PRIMARY KEY", "UNIQUE"]
    columns: tuple[str, ...]
    name: str | None = None


class LoadHistoryRecord(NamedTuple):
    """Represents a record in the INFORMATION_SCHEMA.LOAD_HISTORY table."""

    schema_name: str
    file_name: str
    table_name: str
    last_load_time: str  # ISO8601 datetime with timezone
    status: str
    row_count: int
    row_parsed: int
    first_error_message: str | None
    first_error_line_number: int | None
    first_error_character_position: int | None
    first_error_col_name: str | None
    error_count: int
    error_limit: int | None


@dataclass(frozen=True)
class PermanentTable:
    """Resolved permanent table identity (logical Snowflake database/schema/table names)."""

    database: str
    schema: str
    table: str
    from_public_fallback: bool = False

    def duckdb_table_sql(self) -> str:
        return exp.Table(
            catalog=exp.Identifier(this=self.database, quoted=True),
            db=exp.Identifier(this=self.schema, quoted=True),
            this=exp.Identifier(this=self.table, quoted=True),
        ).sql(dialect=FakesnowDuckDB)


def _enc_key(database: str, schema: str, table: str) -> tuple[str, str, str]:
    return encode_ident(database), encode_ident(schema), encode_ident(table)


def _temp_from_row(row: tuple[Any, ...]) -> TempTable:
    db, schema, tbl, temp_id, physical_name, owner_schema_oid, kind = row
    return TempTable(
        decode_ident(db),
        decode_ident(schema),
        decode_ident(tbl),
        temp_id,
        physical_name,
        owner_schema_oid,
        kind=kind or "TABLE",
    )


def _load_history_table_sql(database: str) -> str:
    return exp.Table(
        catalog=exp.Identifier(this=database, quoted=True),
        db=exp.Identifier(this="_fs_information_schema", quoted=False),
        this=exp.Identifier(this="_fs_load_history", quoted=False),
    ).sql(dialect=FakesnowDuckDB)


def _per_db_columns_ext_sql(database: str) -> str:
    return exp.Table(
        catalog=exp.Identifier(this=database, quoted=True),
        db=exp.Identifier(this="_fs_information_schema", quoted=False),
        this=exp.Identifier(this="_fs_columns_ext", quoted=False),
    ).sql(dialect=FakesnowDuckDB)


@dataclass(frozen=True)
class TempTable:
    """Resolved session-local temporary table or view with logical and physical storage identity."""

    database: str
    schema: str
    table: str
    temp_id: str
    physical_name: str
    owner_schema_oid: int
    kind: RelationKind = "TABLE"

    def duckdb_table_sql(self) -> str:
        return f"{TEMP_CATALOG}.{TEMP_SCHEMA}.{self.physical_name}"


ResolvedTable = PermanentTable | TempTable

_PERM_CONSTRAINTS_TABLE = "_fs_global._fs_information_schema._fs_constraints"


def stage_not_found_error(fqname: str) -> snowflake.connector.errors.ProgrammingError:
    """Build a missing-stage error using Snowflake's table-stage identifier quoting."""
    namespace, _, stage_name = fqname.rpartition(".")
    if is_table_stage(stage_name):
        fqname = f"{namespace}.{exp.to_identifier(stage_name, quoted=True).sql(dialect='snowflake')}"
    return snowflake.connector.errors.ProgrammingError(
        msg=f"SQL compilation error:\nStage '{fqname}' does not exist or not authorized.",
        errno=2003,
        sqlstate="02000",
    )


def _normalise_stage_part(part: str) -> str:
    return f"%{normalize_ident(part[1:])}" if is_table_stage(part) else normalize_ident(part)


def parts_from_var(var: str, current_database: str | None, current_schema: str | None) -> tuple[str, str, str]:
    """Parse a 1-, 2-, or 3-part stage/file-format name into logical (database, schema, name)."""
    parts = var.split(".")
    if len(parts) == 3:
        return normalize_ident(parts[0]), normalize_ident(parts[1]), _normalise_stage_part(parts[2])
    if len(parts) == 2:
        assert current_database, "Current database must be set when stage name is not fully qualified"
        return current_database, normalize_ident(parts[0]), _normalise_stage_part(parts[1])
    if len(parts) == 1:
        assert current_database, "Current database must be set when stage name is not fully qualified"
        assert current_schema, "Current schema must be set when stage name is not fully qualified"
        return current_database, current_schema, _normalise_stage_part(parts[0])
    raise ValueError(f"Invalid stage name: {var}")


def _norm_enc_key(enc_db: str, enc_schema: str, enc_table: str) -> LogicalName:
    """Normalize an encoded DuckDB relation key to match upper(catalog)/upper(schema)/exact(table)."""
    return (enc_db.upper(), enc_schema.upper(), enc_table)


_META_ANY = 1
_META_SCALE = 2
_META_TZ = 4
_META_LENGTH = 8


class ColumnMetaIndex:
    """Shared conservative bitmask index of permanent relations with erased ColumnMeta overrides.

    Monotonic superset across sessions (entries are OR'd on write/rename/reopen and never dropped),
    so misses guarantee no _fs_columns_ext rows exist while hits fall back to querying DuckDB.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._flags: dict[LogicalName, int] = {}
        self.all_flags = 0

    def record(self, norm_key: LogicalName, flags: int) -> None:
        with self._lock:
            self._flags[norm_key] = self._flags.get(norm_key, 0) | flags
            self.all_flags |= flags

    def rename(self, old_key: LogicalName, new_key: LogicalName) -> None:
        with self._lock:
            if flags := self._flags.get(old_key, 0):
                self._flags[new_key] = self._flags.get(new_key, 0) | flags

    def flags_for(self, norm_key: LogicalName) -> int:
        return self._flags.get(norm_key, 0)


class TableMetadataStore:
    """Owns DuckDB metadata tables, overlay views, comments, text lengths, load history, stages, formats, and users."""

    def __init__(self, duck_conn: DuckDBPyConnection, meta_index: ColumnMetaIndex) -> None:
        self._duck_conn = duck_conn
        self._initialized = False
        self._meta_index = meta_index
        self._temp_flags: dict[str, int] = {}

    def may_have_column_meta(self) -> bool:
        return bool(self._meta_index.all_flags or self._temp_flags)

    def may_have_refinable_meta(self, *, include_scale: bool, include_tz: bool, include_length: bool) -> bool:
        mask = (
            (_META_SCALE if include_scale else 0)
            | (_META_TZ if include_tz else 0)
            | (_META_LENGTH if include_length else 0)
        )
        return bool((self._meta_index.all_flags & mask) or any(f & mask for f in self._temp_flags.values()))

    def may_have_scaled_columns(self, target: ResolvedTable) -> bool:
        if isinstance(target, TempTable):
            return bool(self._temp_flags.get(target.temp_id, 0) & _META_SCALE)
        return bool(
            self._meta_index.flags_for(_norm_enc_key(*_enc_key(target.database, target.schema, target.table)))
            & _META_SCALE
        )

    @property
    def initialized(self) -> bool:
        return self._initialized

    def ensure_initialized(self) -> None:
        if self._initialized:
            return
        self._duck_conn.execute(_SQL_INIT_TEMP_CATALOG)
        self._initialized = True

    def live_temp_tables(self) -> dict[LogicalName, TempTable]:
        if not self._initialized:
            return {}
        rows = self._duck_conn.execute(_SQL_SELECT_LIVE_TEMP_RELATIONS).fetchall()
        return {(t.database, t.schema, t.table): t for t in (_temp_from_row(row) for row in rows)}

    def resolve_qualified_temp(self, database: str, schema: str, table: str) -> TempTable | None:
        if not self._initialized:
            return None
        rows = self._duck_conn.execute(
            f"""
            {_SQL_SELECT_LIVE_TEMP_RELATIONS}
            WHERE r.database_name = ? AND r.schema_name = ? AND r.table_name = ?
            LIMIT 1
            """,
            [*_enc_key(database, schema, table)],
        ).fetchall()
        return _temp_from_row(rows[0]) if rows else None

    def schema_oid(self, database: str, schema: str) -> int | None:
        rows = self._duck_conn.execute(
            """
            SELECT oid FROM duckdb_schemas()
            WHERE upper(database_name) = upper(?) AND upper(schema_name) = upper(?)
              AND schema_name != 'main'
            LIMIT 1
            """,
            [encode_ident(database), encode_ident(schema)],
        ).fetchall()
        return int(rows[0][0]) if rows else None

    def permanent_relation_kind(self, database: str, schema: str, table: str) -> RelationKind | None:
        enc = _enc_key(database, schema, table)
        rows = self._duck_conn.execute(
            """
            SELECT 'TABLE' FROM duckdb_tables()
            WHERE NOT temporary
              AND upper(database_name) = upper(?)
              AND upper(schema_name) = upper(?)
              AND table_name = ?
            UNION ALL
            SELECT 'VIEW' FROM duckdb_views()
            WHERE NOT temporary
              AND upper(database_name) = upper(?)
              AND upper(schema_name) = upper(?)
              AND view_name = ?
            LIMIT 1
            """,
            [*enc, *enc],
        ).fetchall()
        return rows[0][0] if rows else None

    def permanent_relation_exists(self, database: str, schema: str, table: str) -> bool:
        return self.permanent_relation_kind(database, schema, table) is not None

    def permanent_table_exists_exact(self, logical_db: str, logical_schema: str, logical_table: str) -> bool:
        rows = self._duck_conn.execute(
            """
            SELECT 1 FROM duckdb_tables()
            WHERE NOT temporary
              AND database_name = ?
              AND schema_name = ?
              AND table_name = ?
            LIMIT 1
            """,
            [*_enc_key(logical_db, logical_schema, logical_table)],
        ).fetchall()
        return bool(rows)

    def table_columns(self, target: ResolvedTable) -> list[tuple[str, str]]:
        """Return logical (column_name, duckdb_type) pairs for a resolved table via DESCRIBE."""
        rows = self._duck_conn.execute(f"DESCRIBE {target.duckdb_table_sql()}").fetchall()
        return [(decode_ident(str(row[0])), str(row[1])) for row in rows]

    def has_loaded_file(self, target: ResolvedTable, file_name: str) -> bool:
        if isinstance(target, TempTable):
            rows = self._duck_conn.execute(
                f"SELECT 1 FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_LOAD_HISTORY_TABLE} "
                "WHERE temp_id = ? AND file_name = ? LIMIT 1",
                [target.temp_id, file_name],
            ).fetchall()
            return bool(rows)

        rows = self._duck_conn.execute(
            f"SELECT 1 FROM {_load_history_table_sql(target.database)} "
            "WHERE FILE_NAME = ? AND TABLE_NAME = ? AND SCHEMA_NAME = ? LIMIT 1",
            [file_name, target.table, target.schema],
        ).fetchall()
        return bool(rows)

    def record_load_history(self, target: ResolvedTable, records: Sequence[LoadHistoryRecord]) -> None:
        if isinstance(target, TempTable):
            self._duck_conn.executemany(
                f"INSERT INTO {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_LOAD_HISTORY_TABLE} "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [(target.temp_id, h.file_name, *h[3:]) for h in records],
            )
            return

        self._duck_conn.executemany(
            f"INSERT INTO {_load_history_table_sql(target.database)} VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [tuple(h) for h in records],
        )

    def register_temp_table(self, table: TempTable, *, replaced: TempTable | None = None) -> None:
        self.ensure_initialized()
        if replaced is not None:
            self.remove_temp_table(replaced, drop_physical=True)
        self._duck_conn.execute(
            f"""
            INSERT INTO {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CATALOG_TABLE}
                (temp_id, physical_name, database_name, schema_name, table_name,
                 owner_schema_oid, created_at, last_altered)
            VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            """,
            [
                table.temp_id,
                table.physical_name,
                *_enc_key(table.database, table.schema, table.table),
                table.owner_schema_oid,
            ],
        )

    def remove_temp_table(self, table: TempTable, *, drop_physical: bool) -> None:
        for meta_table in (TEMP_CATALOG_TABLE, TEMP_COLUMNS_EXT_TABLE, TEMP_CONSTRAINTS_TABLE, TEMP_LOAD_HISTORY_TABLE):
            self._duck_conn.execute(
                f"DELETE FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{meta_table} WHERE temp_id = ?",
                [table.temp_id],
            )
        self._temp_flags.pop(table.temp_id, None)
        if drop_physical:
            self._duck_conn.execute(f"DROP {table.kind} IF EXISTS {TEMP_CATALOG}.{TEMP_SCHEMA}.{table.physical_name}")

    def rename_temp_table(self, table: TempTable) -> None:
        self._duck_conn.execute(
            f"""
            UPDATE {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CATALOG_TABLE}
            SET database_name = ?, schema_name = ?, table_name = ?,
                owner_schema_oid = ?, last_altered = CURRENT_TIMESTAMP
            WHERE temp_id = ?
            """,
            [*_enc_key(table.database, table.schema, table.table), table.owner_schema_oid, table.temp_id],
        )

    def touch_temp_last_altered(self, temp_id: str) -> None:
        self._duck_conn.execute(
            f"""
            UPDATE {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CATALOG_TABLE}
            SET last_altered = CURRENT_TIMESTAMP
            WHERE temp_id = ?
            """,
            [temp_id],
        )

    def refresh_columns_ext_view(self) -> None:
        """Rebuild _fs_global._fs_columns_ext as a UNION ALL view over attached per-database tables."""
        rows = self._duck_conn.execute(
            "SELECT database_name FROM duckdb_tables() "
            "WHERE schema_name = '_fs_information_schema' AND table_name = '_fs_columns_ext' "
            "ORDER BY database_name"
        ).fetchall()
        self._duck_conn.execute(global_columns_ext_view_sql([str(r[0]) for r in rows]))

    def seed_database_column_meta(self, logical_db: str) -> None:
        """Seed shared ColumnMetaIndex from an existing persistent database's _fs_columns_ext table."""
        rows = self._duck_conn.execute(
            f"SELECT table_schema, table_name, bool_or(scale IS NOT NULL), bool_or(data_type IS NOT NULL), "
            f"bool_or(length IS NOT NULL) "
            f"FROM {_per_db_columns_ext_sql(logical_db)} GROUP BY 1, 2"
        ).fetchall()
        enc_db = encode_ident(logical_db)
        for enc_schema, enc_table, has_scale, has_tz, has_length in rows:
            flags = (
                _META_ANY
                | (_META_SCALE if has_scale else 0)
                | (_META_TZ if has_tz else 0)
                | (_META_LENGTH if has_length else 0)
            )
            self._meta_index.record(_norm_enc_key(enc_db, str(enc_schema), str(enc_table)), flags)

    def delete_schema_meta(self, database: str, schema: str) -> None:
        """Delete permanent table metadata for all tables in a dropped schema."""
        enc_db, enc_schema = encode_ident(database), encode_ident(schema)
        self._duck_conn.execute(
            f"DELETE FROM {_PERM_CONSTRAINTS_TABLE} WHERE database_name = ? AND schema_name = ?",
            [enc_db, enc_schema],
        )
        with contextlib.suppress(duckdb.CatalogException):
            self._duck_conn.execute(
                f"DELETE FROM {_per_db_columns_ext_sql(database)} WHERE table_schema = ?",
                [enc_schema],
            )

    def delete_permanent_table_meta(self, target: PermanentTable) -> None:
        enc_key = [*_enc_key(target.database, target.schema, target.table)]
        self._duck_conn.execute(
            f"DELETE FROM {_PERM_CONSTRAINTS_TABLE} WHERE database_name = ? AND schema_name = ? AND table_name = ?",
            enc_key,
        )
        with contextlib.suppress(duckdb.CatalogException):
            self._duck_conn.execute(
                f"DELETE FROM {_per_db_columns_ext_sql(target.database)} WHERE table_schema = ? AND table_name = ?",
                enc_key[1:],
            )

    def _column_ext_target(self, target: ResolvedTable) -> tuple[str, str, str, list[str]]:
        """Return the single authoritative _fs_columns_ext table and key predicate for target."""
        if isinstance(target, TempTable):
            return (
                f"{TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_COLUMNS_EXT_TABLE}",
                "temp_id",
                "temp_id = ?",
                [target.temp_id],
            )
        _, enc_schema, enc_tbl = _enc_key(target.database, target.schema, target.table)
        return (
            _per_db_columns_ext_sql(target.database),
            "table_schema, table_name",
            "table_schema = ? AND table_name = ?",
            [enc_schema, enc_tbl],
        )

    def relation_columns(self, target: ResolvedTable) -> set[str]:
        """Return logical column names currently on target (empty if relation does not exist)."""
        key = (
            [TEMP_CATALOG, TEMP_SCHEMA, target.physical_name]
            if isinstance(target, TempTable)
            else [*_enc_key(target.database, target.schema, target.table)]
        )
        rows = self._duck_conn.execute(
            "SELECT column_name FROM duckdb_columns() WHERE database_name = ? AND schema_name = ? AND table_name = ?",
            key,
        ).fetchall()
        return {decode_ident(str(col)) for (col,) in rows}

    def rename_permanent_table_meta(self, old: PermanentTable, new: PermanentTable) -> None:
        self.delete_permanent_table_meta(new)
        old_key = _enc_key(old.database, old.schema, old.table)
        new_key = _enc_key(new.database, new.schema, new.table)
        self._duck_conn.execute(
            f"UPDATE {_PERM_CONSTRAINTS_TABLE} SET database_name = ?, schema_name = ?, table_name = ? "
            "WHERE database_name = ? AND schema_name = ? AND table_name = ?",
            [*new_key, *old_key],
        )
        if old.database.upper() == new.database.upper():
            self._meta_index.rename(_norm_enc_key(*old_key), _norm_enc_key(*new_key))
            self._duck_conn.execute(
                f"UPDATE {_per_db_columns_ext_sql(old.database)} SET table_schema = ?, table_name = ? "
                "WHERE table_schema = ? AND table_name = ?",
                [new_key[1], new_key[2], old_key[1], old_key[2]],
            )
        else:
            metas = self.read_column_meta(old)
            self._meta_index.rename(_norm_enc_key(*old_key), _norm_enc_key(*new_key))
            self._duck_conn.execute(
                f"DELETE FROM {_per_db_columns_ext_sql(old.database)} WHERE table_schema = ? AND table_name = ?",
                [old_key[1], old_key[2]],
            )
            if metas:
                self.write_column_meta(new, metas)

    def move_permanent_table(self, old: PermanentTable, new: PermanentTable) -> None:
        """Move a permanent table across schemas or databases by recreating its DDL, data, comments, and metadata."""
        enc_old = _enc_key(old.database, old.schema, old.table)
        enc_new = _enc_key(new.database, new.schema, new.table)
        rows = self._duck_conn.execute(
            """
            SELECT sql, comment FROM duckdb_tables()
            WHERE NOT temporary
              AND upper(database_name) = upper(?)
              AND upper(schema_name) = upper(?)
              AND table_name = ?
            LIMIT 1
            """,
            [*enc_old],
        ).fetchall()
        if not rows:
            return
        ddl_sql, table_comment = rows[0]
        col_comments = self._duck_conn.execute(
            """
            SELECT column_name, comment FROM duckdb_columns()
            WHERE upper(database_name) = upper(?)
              AND upper(schema_name) = upper(?)
              AND table_name = ?
              AND comment IS NOT NULL
            """,
            [*enc_old],
        ).fetchall()

        create_expr = sqlglot.parse_one(ddl_sql, read="duckdb")
        assert isinstance(create_expr, exp.Create) and isinstance(create_expr.this, exp.Schema)
        create_expr.this.set(
            "this",
            exp.Table(
                catalog=exp.Identifier(this=enc_new[0], quoted=True),
                db=exp.Identifier(this=enc_new[1], quoted=True),
                this=exp.Identifier(this=enc_new[2], quoted=True),
            ),
        )
        self._duck_conn.execute(create_expr.sql(dialect="duckdb"))
        self._duck_conn.execute(f"INSERT INTO {new.duckdb_table_sql()} SELECT * FROM {old.duckdb_table_sql()}")

        if table_comment is not None:
            self.write_table_comment(new, table_comment)
        for col_name, col_comment in col_comments:
            col_sql = exp.Identifier(this=col_name, quoted=True).sql(dialect="duckdb")
            comment_lit = exp.Literal.string(col_comment).sql(dialect="duckdb")
            self._duck_conn.execute(f"COMMENT ON COLUMN {new.duckdb_table_sql()}.{col_sql} IS {comment_lit}")

        self.rename_permanent_table_meta(old, new)
        if old.database.upper() == new.database.upper():
            self._duck_conn.execute(
                f"UPDATE {_load_history_table_sql(new.database)} "
                "SET SCHEMA_NAME = ?, TABLE_NAME = ? "
                "WHERE SCHEMA_NAME = ? AND TABLE_NAME = ?",
                [new.schema, new.table, old.schema, old.table],
            )
        self._duck_conn.execute(f"DROP TABLE {old.duckdb_table_sql()}")

    def rename_schema(self, database: str, old_schema: str, new_schema: str) -> None:
        """Emulate ALTER SCHEMA RENAME TO in DuckDB by moving objects to a new schema and dropping the old one."""
        enc_db = encode_ident(database)
        enc_old = encode_ident(old_schema)
        enc_new = encode_ident(new_schema)
        db_sql = exp.Identifier(this=enc_db, quoted=True).sql(dialect="duckdb")
        old_sql = exp.Identifier(this=enc_old, quoted=True).sql(dialect="duckdb")
        new_sql = exp.Identifier(this=enc_new, quoted=True).sql(dialect="duckdb")

        self._duck_conn.execute(f"CREATE SCHEMA {db_sql}.{new_sql}")

        tables = self._duck_conn.execute(
            """
            SELECT table_name FROM duckdb_tables()
            WHERE NOT temporary
              AND upper(database_name) = upper(?)
              AND upper(schema_name) = upper(?)
            """,
            [enc_db, enc_old],
        ).fetchall()
        for (table_name,) in tables:
            logical_table = decode_ident(str(table_name))
            self.move_permanent_table(
                PermanentTable(database, old_schema, logical_table),
                PermanentTable(database, new_schema, logical_table),
            )

        views = self._duck_conn.execute(
            """
            SELECT view_name, sql FROM duckdb_views()
            WHERE NOT temporary
              AND upper(database_name) = upper(?)
              AND upper(schema_name) = upper(?)
            """,
            [enc_db, enc_old],
        ).fetchall()
        for view_name, view_sql in views:
            view_expr = sqlglot.parse_one(view_sql, read="duckdb")
            assert isinstance(view_expr, exp.Create)
            view_expr.set(
                "this",
                exp.Table(
                    catalog=exp.Identifier(this=enc_db, quoted=True),
                    db=exp.Identifier(this=enc_new, quoted=True),
                    this=exp.Identifier(this=view_name, quoted=True),
                ),
            )
            if view_expr.expression is not None:
                for ref in view_expr.expression.find_all(exp.Table):
                    if isinstance(ref.args.get("db"), exp.Identifier) and ref.db.upper() == enc_old.upper():
                        ref.set("db", exp.Identifier(this=enc_new, quoted=True))
            self._duck_conn.execute(view_expr.sql(dialect="duckdb"))
            logical_view = decode_ident(str(view_name))
            self.rename_permanent_table_meta(
                PermanentTable(database, old_schema, logical_view),
                PermanentTable(database, new_schema, logical_view),
            )

        if self._initialized:
            new_oid = self.schema_oid(database, new_schema)
            assert new_oid is not None
            self._duck_conn.execute(
                f"""
                UPDATE {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CATALOG_TABLE}
                SET schema_name = ?, owner_schema_oid = ?
                WHERE upper(database_name) = upper(?) AND upper(schema_name) = upper(?)
                """,
                [enc_new, new_oid, enc_db, enc_old],
            )

        self._duck_conn.execute(
            """
            UPDATE _fs_global._fs_information_schema._fs_stages
            SET schema_name = ?
            WHERE database_name = ? AND schema_name = ?
            """,
            [new_schema, database, old_schema],
        )
        self._duck_conn.execute(
            """
            UPDATE _fs_global._fs_information_schema._fs_file_formats
            SET schema_name = ?
            WHERE database_name = ? AND schema_name = ?
            """,
            [new_schema, database, old_schema],
        )

        self._duck_conn.execute(f"DROP SCHEMA {db_sql}.{old_sql} CASCADE")

    def _constraint_target(self, target: ResolvedTable) -> tuple[str, str, list[str]]:
        if isinstance(target, TempTable):
            return f"{TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CONSTRAINTS_TABLE}", "temp_id = ?", [target.temp_id]
        return (
            "_fs_global._fs_information_schema._fs_constraints",
            "database_name = ? AND schema_name = ? AND table_name = ?",
            [*_enc_key(target.database, target.schema, target.table)],
        )

    def write_constraints(self, target: ResolvedTable, constraints: Sequence[DeclaredConstraint]) -> None:
        """Record constraints declared on a table, which Snowflake records but does not enforce."""
        table_sql, _, key_params = self._constraint_target(target)
        cols = "temp_id" if isinstance(target, TempTable) else "database_name, schema_name, table_name"
        placeholders = ", ".join(["?"] * (len(key_params) + 3))
        self._duck_conn.executemany(
            f"INSERT INTO {table_sql} ({cols}, constraint_type, constraint_column_names, constraint_name) "
            f"VALUES ({placeholders})",
            [(*key_params, c.constraint_type, [encode_ident(col) for col in c.columns], c.name) for c in constraints],
        )

    def has_enforced_constraints(self, target: ResolvedTable) -> bool:
        """Whether duckdb holds constraints for this table, which only hybrid tables have.

        Snowflake enforces constraints on hybrid tables and only records them on standard tables, so
        duckdb having none is how a standard table is told apart from a hybrid one.
        """
        if isinstance(target, TempTable):
            return False
        rows = self._duck_conn.execute(
            """
            SELECT 1 FROM duckdb_constraints()
            WHERE lower(database_name) = lower(?)
              AND lower(schema_name) = lower(?)
              AND lower(table_name) = lower(?)
              AND constraint_type IN ('PRIMARY KEY', 'UNIQUE')
            LIMIT 1
            """,
            [*_enc_key(target.database, target.schema, target.table)],
        ).fetchall()
        return bool(rows)

    def rename_constraint_column(self, target: ResolvedTable, old_column: str, new_column: str) -> None:
        """Keep the recorded constraints naming the column after a rename."""
        if old_column == new_column:
            return
        enc_old, enc_new = encode_ident(old_column), encode_ident(new_column)
        table_sql, where_sql, key_params = self._constraint_target(target)
        self._duck_conn.execute(
            f"""
            UPDATE {table_sql}
            SET constraint_column_names = list_transform(
                constraint_column_names, lambda c: CASE WHEN c = ? THEN ? ELSE c END
            )
            WHERE {where_sql} AND list_contains(constraint_column_names, ?)
            """,
            [enc_old, enc_new, *key_params, enc_old],
        )

    def delete_constraint_columns(self, target: ResolvedTable, columns: Sequence[str]) -> None:
        """Forget constraints that reference any of the dropped columns."""
        table_sql, where_sql, key_params = self._constraint_target(target)
        self._duck_conn.execute(
            f"DELETE FROM {table_sql} WHERE {where_sql} AND list_has_any(constraint_column_names, ?)",
            [*key_params, [encode_ident(c) for c in columns]],
        )

    def reset_permanent_table(self, target: PermanentTable) -> None:
        self.delete_permanent_table_meta(target)
        # A newly created table object has no load history.
        self._duck_conn.execute(
            f"DELETE FROM {_load_history_table_sql(target.database)} WHERE SCHEMA_NAME = ? AND TABLE_NAME = ?",
            [target.schema, target.table],
        )

    def write_table_comment(
        self,
        target: ResolvedTable,
        comment: str,
        *,
        touch_last_altered: bool = False,
    ) -> None:
        comment_lit = exp.Literal.string(comment).sql(dialect="duckdb")
        self._duck_conn.execute(f"COMMENT ON TABLE {target.duckdb_table_sql()} IS {comment_lit}")
        if touch_last_altered and isinstance(target, TempTable):
            self.touch_temp_last_altered(target.temp_id)

    def write_column_meta(self, target: ResolvedTable, metas: Mapping[str, ColumnMeta]) -> None:
        """Upsert erased Snowflake column metadata, deleting rows whose attributes all clear to None."""
        if not metas:
            return
        to_delete = [col for col, m in metas.items() if not m]
        if to_delete:
            self.delete_column_meta(target, to_delete)
        to_upsert = [(col, m) for col, m in metas.items() if m]
        if not to_upsert:
            return
        if isinstance(target, TempTable):
            self.ensure_initialized()
        table_sql, key_cols, _, key_params = self._column_ext_target(target)
        placeholders = ", ".join(["?"] * (len(key_params) + 5))
        flags = (
            _META_ANY
            | (_META_SCALE if any(m.scale is not None for _, m in to_upsert) else 0)
            | (_META_TZ if any(m.data_type is not None for _, m in to_upsert) else 0)
            | (_META_LENGTH if any(m.length is not None for _, m in to_upsert) else 0)
        )
        if not isinstance(target, TempTable):
            self._meta_index.record(_norm_enc_key(*_enc_key(target.database, target.schema, target.table)), flags)
        self._duck_conn.executemany(
            f"INSERT INTO {table_sql} ({key_cols}, column_name, data_type, length, scale, is_fixed) "
            f"VALUES ({placeholders}) "
            f"ON CONFLICT ({key_cols}, column_name) DO UPDATE SET "
            "data_type = excluded.data_type, "
            "length = excluded.length, "
            "scale = excluded.scale, "
            "is_fixed = excluded.is_fixed",
            [
                (
                    *key_params,
                    encode_ident(col),
                    m.data_type.value.upper() if m.data_type is not None else None,
                    m.length,
                    m.scale,
                    m.is_fixed,
                )
                for col, m in to_upsert
            ],
        )
        if isinstance(target, TempTable):
            self._temp_flags[target.temp_id] = self._temp_flags.get(target.temp_id, 0) | flags

    def read_column_meta(self, src: ResolvedTable) -> dict[str, ColumnMeta]:
        """Read all stored ColumnMeta entries for a resolved relation, keyed by logical column name."""
        if isinstance(src, TempTable):
            return self.relation_column_meta(TEMP_CATALOG, TEMP_SCHEMA, src.physical_name)
        return self.relation_column_meta(*_enc_key(src.database, src.schema, src.table))

    def relation_column_meta(self, duck_catalog: str, duck_schema: str, duck_table: str) -> dict[str, ColumnMeta]:
        """Return logical {column_name: ColumnMeta} overrides for a DuckDB physical table/view reference."""
        if duck_catalog == TEMP_CATALOG and duck_schema == TEMP_SCHEMA and duck_table.startswith(TEMP_TABLE_PREFIX):
            if not self._temp_flags.get(duck_table.removeprefix(TEMP_TABLE_PREFIX)):
                return {}
            rows = self._duck_conn.execute(
                f"""
                SELECT ext.column_name, ext.data_type, ext.length, ext.scale, ext.is_fixed
                FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_COLUMNS_EXT_TABLE} ext
                JOIN {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CATALOG_TABLE} r
                  ON r.temp_id = ext.temp_id
                WHERE r.physical_name = ?
                """,
                [duck_table],
            ).fetchall()
        else:
            if not self._meta_index.flags_for(_norm_enc_key(duck_catalog, duck_schema, duck_table)):
                return {}
            ident_db = duck_catalog.replace('"', '""')
            rows = self._duck_conn.execute(
                f"""
                SELECT column_name, data_type, length, scale, is_fixed
                FROM "{ident_db}"._fs_information_schema._fs_columns_ext
                WHERE upper(table_schema) = upper(?)
                  AND table_name = ?
                """,
                [duck_schema, duck_table],
            ).fetchall()
        return {
            decode_ident(str(col)): ColumnMeta(
                data_type=TypeKind(str(dt).lower()) if dt is not None else None,
                length=int(length) if length is not None else None,
                scale=int(scale) if scale is not None else None,
                is_fixed=bool(is_fixed) if is_fixed is not None else None,
            )
            for col, dt, length, scale, is_fixed in rows
        }

    def view_column_meta(
        self,
        table: exp.Table,
        current_database: str | None,
        current_schema: str | None,
    ) -> dict[str, ColumnMeta]:
        """If a bound Table is a user view with erasable Snowflake column types, return {logical_col: ColumnMeta}."""
        if table.catalog == TEMP_CATALOG and table.db == TEMP_SCHEMA and table.name.startswith(TEMP_TABLE_PREFIX):
            key = (TEMP_CATALOG, TEMP_SCHEMA, table.name)
        else:
            logical_name = ident_logical(table.this)
            logical_db = ident_logical(table.args.get("catalog")) or current_database
            logical_schema = ident_logical(table.args.get("db")) or current_schema
            if not (logical_db and logical_schema and logical_name) or logical_schema == "_FS_INFORMATION_SCHEMA":
                return {}
            key = _enc_key(logical_db, logical_schema, logical_name)

        rows = self._duck_conn.execute(
            "SELECT c.column_name, c.data_type, v.database_name, v.schema_name, v.view_name FROM duckdb_views() v "
            "JOIN duckdb_columns() c ON c.database_name = v.database_name "
            " AND c.schema_name = v.schema_name AND c.table_name = v.view_name "
            "WHERE upper(v.database_name) = upper(?) AND upper(v.schema_name) = upper(?) AND v.view_name = ?",
            [*key],
        ).fetchall()
        erasable = [row for row in rows if str(row[1]) in ERASABLE_DUCKDB_TYPES]
        if not erasable:
            return {}
        overrides = self.relation_column_meta(str(erasable[0][2]), str(erasable[0][3]), str(erasable[0][4]))
        return {(col := decode_ident(str(row[0]))): overrides.get(col, EMPTY_COLUMN_META) for row in erasable}

    def rename_column_meta(self, target: ResolvedTable, old_column: str, new_column: str) -> None:
        if old_column == new_column or (isinstance(target, TempTable) and not self._initialized):
            return
        table_sql, _, where_sql, key_params = self._column_ext_target(target)
        self._duck_conn.execute(
            f"UPDATE {table_sql} SET column_name = ? WHERE {where_sql} AND column_name = ?",
            [encode_ident(new_column), *key_params, encode_ident(old_column)],
        )

    def delete_column_meta(self, target: ResolvedTable, columns: Sequence[str]) -> None:
        if not columns or (isinstance(target, TempTable) and not self._initialized):
            return
        enc_cols = [encode_ident(c) for c in columns]
        placeholders = ", ".join(["?"] * len(enc_cols))
        table_sql, _, where_sql, key_params = self._column_ext_target(target)
        self._duck_conn.execute(
            f"DELETE FROM {table_sql} WHERE {where_sql} AND column_name IN ({placeholders})",
            [*key_params, *enc_cols],
        )

    def prune_orphaned_temps(self) -> None:
        """Drop physical temp tables whose owning schema was dropped or replaced."""
        try:
            orphans = self._duck_conn.execute(
                f"""
                SELECT r.database_name, r.schema_name, r.table_name, r.temp_id, r.physical_name, r.owner_schema_oid,
                       t.kind
                FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CATALOG_TABLE} r
                LEFT JOIN duckdb_schemas() s
                  ON s.oid = r.owner_schema_oid
                LEFT JOIN {_TEMP_RELATIONS} t
                  ON t.temporary AND t.table_name = r.physical_name
                WHERE s.oid IS NULL
                """
            ).fetchall()
            for row in orphans:
                self.remove_temp_table(_temp_from_row(row), drop_physical=row[6] is not None)
        except duckdb.TransactionException:
            # Never interfere with an active or aborted transaction; stale rows are already
            # hidden from reads and views by the duckdb_schemas() OID join.
            pass

    # --- Stages, File Formats, Users ---

    @staticmethod
    def _check_object_exists(
        conn: DuckDBPyConnection,
        table: str,
        database: str,
        schema: str,
        name: str,
        *,
        replace: bool,
        if_not_exists: bool,
    ) -> str | None:
        if replace:
            return None
        exists = bool(
            conn.execute(
                f"SELECT 1 FROM {table} WHERE name = ? AND database_name = ? AND schema_name = ? LIMIT 1",
                [name, database, schema],
            ).fetchall()
        )
        if not exists:
            return None
        if if_not_exists:
            return f"{name} already exists, statement succeeded."
        raise snowflake.connector.errors.ProgrammingError(
            msg=f"SQL compilation error:\nObject '{name}' already exists.",
            errno=2002,
            sqlstate="42710",
        )

    def create_stage(
        self,
        *,
        database: str,
        schema: str,
        name: str,
        url: str,
        is_temp: bool,
        replace: bool,
        if_not_exists: bool,
        storage: StageStorage,
    ) -> str:
        """Register a named stage and return the Snowflake status message."""
        if msg := self._check_object_exists(
            self._duck_conn,
            "_fs_global._fs_information_schema._fs_stages",
            database,
            schema,
            name,
            replace=replace,
            if_not_exists=if_not_exists,
        ):
            return msg

        fqname = f"{database}.{schema}.{name}"
        if replace:
            storage.delete_stage(fqname)

        now = datetime.datetime.now(datetime.UTC).isoformat()
        cloud = "AWS" if url.startswith("s3://") else None
        stage_type = ("EXTERNAL" if url else "INTERNAL") + (" TEMPORARY" if is_temp else "")
        self._duck_conn.execute(
            f"""
            INSERT {"OR REPLACE" if replace else ""} INTO _fs_global._fs_information_schema._fs_stages
            (created_on, name, database_name, schema_name, url, has_credentials, has_encryption_key, owner,
             comment, region, type, cloud, notification_channel, storage_integration, endpoint, owner_role_type,
             directory_enabled)
            VALUES (?, ?, ?, ?, ?, 'N', 'N', 'SYSADMIN', '', NULL, ?, ?, NULL, NULL, NULL, 'ROLE', 'N')
            """,
            [now, name, database, schema, url, stage_type, cloud],
        )
        return f"Stage area {name} successfully created."

    def drop_stage(
        self,
        *,
        database: str,
        schema: str,
        name: str,
        if_exists: bool,
        storage: StageStorage,
        commit_tx: Callable[[], None],
    ) -> str:
        """Remove a named stage and its local internal files, returning the Snowflake status message."""
        if not self.show_database_exists(database):
            raise snowflake.connector.errors.ProgrammingError(
                msg=f"SQL compilation error:\nDatabase '{database}' does not exist or not authorized.",
                errno=2003,
                sqlstate="02000",
            )
        if not self.show_schema_exists(database, schema):
            raise snowflake.connector.errors.ProgrammingError(
                msg=f"SQL compilation error:\nSchema '{database}.{schema}' does not exist or not authorized.",
                errno=2003,
                sqlstate="02000",
            )

        fqname = f"{database}.{schema}.{name}"
        existing_url = self.lookup_named_stage_url(database, schema, name)
        if existing_url is None:
            if not if_exists:
                raise stage_not_found_error(fqname)
            commit_tx()
            return f"Drop statement executed successfully ({name} already dropped)."

        # Commit any active transaction before writing to _fs_global (DuckDB only allows one DB write per tx).
        commit_tx()
        self._duck_conn.execute(
            """
            DELETE FROM _fs_global._fs_information_schema._fs_stages
            WHERE database_name = ? AND schema_name = ? AND name = ?
            """,
            [database, schema, name],
        )
        if not existing_url:
            storage.delete_stage(fqname)
        return f"{name} successfully dropped."

    def lookup_named_stage_url(self, database: str, schema: str, name: str) -> str | None:
        """Return the URL ('' for internal) of a named stage, or None if not found."""
        rows = self._duck_conn.execute(
            """
            SELECT url FROM _fs_global._fs_information_schema._fs_stages
            WHERE database_name = ? AND schema_name = ? AND name = ?
            LIMIT 1
            """,
            [database, schema, name],
        ).fetchall()
        return str(rows[0][0]) if rows else None

    def create_file_format(
        self,
        *,
        database: str,
        schema: str,
        name: str,
        format_type: str,
        options: dict[str, Any],
        comment: str,
        replace: bool,
        if_not_exists: bool,
    ) -> str:
        """Register a named file format on a separate metadata cursor (outside caller's DML transaction)."""
        with self._duck_conn.cursor() as meta_conn:
            if msg := self._check_object_exists(
                meta_conn,
                "_fs_global._fs_information_schema._fs_file_formats",
                database,
                schema,
                name,
                replace=replace,
                if_not_exists=if_not_exists,
            ):
                return msg

            now = datetime.datetime.now(datetime.UTC).isoformat()
            meta_conn.execute(
                f"""
                INSERT {"OR REPLACE" if replace else ""} INTO _fs_global._fs_information_schema._fs_file_formats
                (created_on, name, database_name, schema_name, type, options, comment)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                [now, name, database, schema, format_type, json.dumps(options), comment],
            )
        return f"File format {name} successfully created."

    def lookup_file_format(
        self,
        name: str,
        current_database: str | None,
        current_schema: str | None,
    ) -> dict[str, Any]:
        """Return the named format's options for COPY, raising if it does not exist."""
        database_name, schema_name, format_name = parts_from_var(name, current_database, current_schema)
        rows = self._duck_conn.execute(
            """
            SELECT options FROM _fs_global._fs_information_schema._fs_file_formats
            WHERE database_name = ? AND schema_name = ? AND name = ?
            """,
            [database_name, schema_name, format_name],
        ).fetchall()
        if rows:
            return cast(dict[str, Any], json.loads(rows[0][0]))

        raise snowflake.connector.errors.ProgrammingError(
            msg=f"SQL compilation error:\nFile format '{format_name}' does not exist or not authorized.",
            errno=2003,
            sqlstate="02000",
        )

    def create_user(self, name: str) -> str:
        """Insert a user row into _fs_users and return the Snowflake status message."""
        self._duck_conn.execute(
            """
            INSERT INTO _fs_global._fs_information_schema._fs_users (name, created_on)
            VALUES (?, CURRENT_TIMESTAMP)
            """,
            [name],
        )
        return f"User {name} successfully created."

    def show_database_exists(self, logical_db: str) -> bool:
        with self._duck_conn.cursor() as cur:
            return bool(
                cur.execute(
                    "SELECT 1 FROM _fs_global._fs_information_schema._fs_show_databases WHERE name = ? LIMIT 1",
                    [logical_db],
                ).fetchone()
            )

    def show_schema_exists(self, logical_db: str, logical_schema: str) -> bool:
        with self._duck_conn.cursor() as cur:
            return bool(
                cur.execute(
                    "SELECT 1 FROM _fs_global._fs_information_schema._fs_show_schemas "
                    "WHERE database_name = ? AND name = ? LIMIT 1",
                    [logical_db, logical_schema],
                ).fetchone()
            )
