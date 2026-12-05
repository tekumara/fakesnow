"""DuckDB-backed persistence and catalog queries for permanent and temporary table metadata."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal, NamedTuple

import duckdb
from duckdb import DuckDBPyConnection
from sqlglot import exp

from fakesnow import info_schema

TEMP_CATALOG = "temp"
TEMP_SCHEMA = "main"
TEMP_TABLE_PREFIX = "_fs_temp_tbl_"
TEMP_CATALOG_TABLE = "_fs_temp_tables"
TEMP_COLUMNS_EXT_TABLE = "_fs_temp_columns_ext"
TEMP_LOAD_HISTORY_TABLE = "_fs_temp_load_history"
TEMP_INFO_TABLES_VIEW = "_fs_temp_info_tables"
TEMP_INFO_COLUMNS_VIEW = "_fs_temp_info_columns"
TEMP_INFO_LOAD_HISTORY_VIEW = "_fs_temp_info_load_history"
# Snowflake's maximum VARCHAR byte size is 128 MiB; UTF-8 characters use up to 4 bytes.
MAX_VARCHAR_OCTET_LENGTH = 134217728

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
    character_maximum_length INTEGER,
    character_octet_length INTEGER,
    data_type VARCHAR,
    PRIMARY KEY (temp_id, column_name)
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
    info_schema.tables_projection_sql(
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

CREATE OR REPLACE TEMPORARY VIEW {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_INFO_COLUMNS_VIEW} AS
SELECT
{
    info_schema.columns_projection_sql(
        table_catalog="r.database_name",
        table_schema="r.schema_name",
        table_name="r.table_name",
        char_max_length="ext.character_maximum_length",
        char_octet_length="ext.character_octet_length",
        data_type="ext.data_type",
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

CREATE OR REPLACE TEMPORARY VIEW {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_INFO_LOAD_HISTORY_VIEW} AS
SELECT
    r.database_name AS DATABASE_NAME,
    r.schema_name AS SCHEMA_NAME,
    lh.file_name AS FILE_NAME,
    r.table_name AS TABLE_NAME,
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


class ColumnMetadata(NamedTuple):
    """Snowflake column metadata DuckDB doesn't keep: a VARCHAR length, or a declared type DuckDB stores as another."""

    column_name: str
    character_maximum_length: int | None = None
    data_type: str | None = None


@dataclass(frozen=True)
class PermanentTable:
    """Resolved permanent table identity."""

    database: str
    schema: str
    table: str
    from_public_fallback: bool = False

    @property
    def is_temporary(self) -> Literal[False]:
        return False

    @property
    def logical_name(self) -> LogicalName:
        return (self.database, self.schema, self.table)

    def duckdb_table_sql(self) -> str:
        return exp.Table(
            catalog=exp.Identifier(this=self.database, quoted=True),
            db=exp.Identifier(this=self.schema, quoted=True),
            this=exp.Identifier(this=self.table, quoted=True),
        ).sql(dialect="duckdb")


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

    @property
    def is_temporary(self) -> Literal[True]:
        return True

    @property
    def logical_name(self) -> LogicalName:
        return (self.database, self.schema, self.table)

    def duckdb_table_sql(self) -> str:
        return f"{TEMP_CATALOG}.{TEMP_SCHEMA}.{self.physical_name}"


ResolvedTable = PermanentTable | TempTable


class TableMetadataStore:
    """Owns DuckDB metadata tables, overlay views, comments, column metadata, and load history."""

    def __init__(self, duck_conn: DuckDBPyConnection) -> None:
        self._duck_conn = duck_conn
        self._initialized = False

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
        return {(row[0], row[1], row[2]): TempTable(*row) for row in rows}

    def resolve_qualified_temp(self, database: str, schema: str, table: str) -> TempTable | None:
        if not self._initialized:
            return None
        rows = self._duck_conn.execute(
            f"""
            {_SQL_SELECT_LIVE_TEMP_RELATIONS}
            WHERE r.database_name = ? AND r.schema_name = ? AND r.table_name = ?
            LIMIT 1
            """,
            [database, schema, table],
        ).fetchall()
        return TempTable(*rows[0]) if rows else None

    def schema_oid(self, database: str, schema: str) -> int | None:
        rows = self._duck_conn.execute(
            """
            SELECT oid FROM duckdb_schemas()
            WHERE upper(database_name) = upper(?) AND upper(schema_name) = upper(?)
            LIMIT 1
            """,
            [database, schema],
        ).fetchall()
        return int(rows[0][0]) if rows else None

    def permanent_relation_exists(self, database: str, schema: str, table: str) -> bool:
        return self.permanent_relation_kind(database, schema, table) is not None

    def permanent_relation_kind(self, database: str, schema: str, table: str) -> RelationKind | None:
        """Return whether a permanent table or view of this name exists, and which."""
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
            [database, schema, table, database, schema, table],
        ).fetchall()
        return rows[0][0] if rows else None

    def has_loaded_file(self, target: ResolvedTable, file_name: str) -> bool:
        if isinstance(target, TempTable):
            if not self._initialized:
                return False
            rows = self._duck_conn.execute(
                f"SELECT 1 FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_LOAD_HISTORY_TABLE} "
                "WHERE temp_id = ? AND file_name = ? LIMIT 1",
                [target.temp_id, file_name],
            ).fetchall()
            return bool(rows)

        rows = self._duck_conn.execute(
            f"SELECT 1 FROM {target.database}._fs_information_schema._fs_load_history "
            "WHERE FILE_NAME = ? AND TABLE_NAME = ? AND SCHEMA_NAME = ? LIMIT 1",
            [file_name, target.table, target.schema],
        ).fetchall()
        return bool(rows)

    def record_load_history(self, target: ResolvedTable, records: Sequence[LoadHistoryRecord]) -> None:
        if not records:
            return
        if isinstance(target, TempTable):
            self.ensure_initialized()
            self._duck_conn.executemany(
                f"INSERT INTO {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_LOAD_HISTORY_TABLE} "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        target.temp_id,
                        h.file_name,
                        h.last_load_time,
                        h.status,
                        h.row_count,
                        h.row_parsed,
                        h.first_error_message,
                        h.first_error_line_number,
                        h.first_error_character_position,
                        h.first_error_col_name,
                        h.error_count,
                        h.error_limit,
                    )
                    for h in records
                ],
            )
            return

        self._duck_conn.executemany(
            f"INSERT INTO {target.database}._fs_information_schema._fs_load_history "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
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
            [table.temp_id, table.physical_name, table.database, table.schema, table.table, table.owner_schema_oid],
        )

    def remove_temp_table(self, table: TempTable, *, drop_physical: bool) -> None:
        for meta_table in (TEMP_CATALOG_TABLE, TEMP_COLUMNS_EXT_TABLE, TEMP_LOAD_HISTORY_TABLE):
            self._duck_conn.execute(
                f"DELETE FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{meta_table} WHERE temp_id = ?",
                [table.temp_id],
            )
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
            [table.database, table.schema, table.table, table.owner_schema_oid, table.temp_id],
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

    def delete_permanent_column_ext(self, target: PermanentTable) -> None:
        self._duck_conn.execute(
            """
            DELETE FROM _fs_global._fs_information_schema._fs_columns_ext
            WHERE ext_table_catalog = ? AND ext_table_schema = ? AND ext_table_name = ?
            """,
            [target.database, target.schema, target.table],
        )

    def reset_permanent_table(self, target: PermanentTable) -> None:
        self.delete_permanent_column_ext(target)
        # A newly created table object has no load history.
        self._duck_conn.execute(
            f"DELETE FROM {target.database}._fs_information_schema._fs_load_history "
            "WHERE SCHEMA_NAME = ? AND TABLE_NAME = ?",
            [target.schema, target.table],
        )

    def rename_permanent_column_ext(self, old: PermanentTable, new: PermanentTable) -> None:
        if old.logical_name == new.logical_name:
            return
        self.delete_permanent_column_ext(new)
        self._duck_conn.execute(
            """
            UPDATE _fs_global._fs_information_schema._fs_columns_ext
            SET ext_table_catalog = ?, ext_table_schema = ?, ext_table_name = ?
            WHERE ext_table_catalog = ? AND ext_table_schema = ? AND ext_table_name = ?
            """,
            [new.database, new.schema, new.table, old.database, old.schema, old.table],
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

    def write_column_metadata(self, target: ResolvedTable, columns: Sequence[ColumnMetadata]) -> None:
        if isinstance(target, TempTable):
            self._duck_conn.executemany(
                f"""
                INSERT INTO {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_COLUMNS_EXT_TABLE}
                    (temp_id, column_name, character_maximum_length, character_octet_length, data_type)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (temp_id, column_name)
                DO UPDATE SET
                    character_maximum_length = excluded.character_maximum_length,
                    character_octet_length = excluded.character_octet_length,
                    data_type = excluded.data_type
                """,
                [
                    (target.temp_id, c.column_name, c.character_maximum_length, _octet_length(c), c.data_type)
                    for c in columns
                ],
            )
            return

        self._duck_conn.executemany(
            """
            INSERT INTO _fs_global._fs_information_schema._fs_columns_ext
                (ext_table_catalog, ext_table_schema, ext_table_name, ext_column_name,
                 ext_character_maximum_length, ext_character_octet_length, ext_data_type)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (ext_table_catalog, ext_table_schema, ext_table_name, ext_column_name)
            DO UPDATE SET
                ext_character_maximum_length = excluded.ext_character_maximum_length,
                ext_character_octet_length = excluded.ext_character_octet_length,
                ext_data_type = excluded.ext_data_type
            """,
            [
                (
                    target.database,
                    target.schema,
                    target.table,
                    c.column_name,
                    c.character_maximum_length,
                    _octet_length(c),
                    c.data_type,
                )
                for c in columns
            ],
        )

    def column_types(self, tables: Sequence[str]) -> list[tuple[str, str, str, str, str | None]]:
        """The declared type of each column of the named tables, in any database or schema.

        A temporary table is named as a query reads it once SessionCatalog has bound it: by its physical
        name in temp.main, unquoted, so spelled in upper case once Snowflake normalizes it.
        """
        rows = self._duck_conn.execute(
            f"""
            SELECT database_name, schema_name, table_name, column_name, ext_data_type
            FROM duckdb_columns()
            LEFT JOIN _fs_global._fs_information_schema._fs_columns_ext
              ON database_name = ext_table_catalog AND schema_name = ext_table_schema
             AND table_name = ext_table_name AND column_name = ext_column_name
            WHERE database_name != '{TEMP_CATALOG}' AND list_contains(?, table_name)
            ORDER BY column_index
            """,
            [list(tables)],
        ).fetchall()
        if self._initialized and (physical_names := [t for t in tables if t.startswith(TEMP_TABLE_PREFIX)]):
            rows += self._duck_conn.execute(
                f"""
                SELECT '{TEMP_CATALOG.upper()}', '{TEMP_SCHEMA.upper()}', upper(c.table_name), c.column_name,
                       ext.data_type
                FROM duckdb_columns() c
                JOIN {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CATALOG_TABLE} r
                  ON c.database_name = '{TEMP_CATALOG}' AND r.physical_name = c.table_name
                LEFT JOIN {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_COLUMNS_EXT_TABLE} ext
                  ON ext.temp_id = r.temp_id AND ext.column_name = c.column_name
                WHERE list_contains(?, c.table_name)
                ORDER BY c.column_index
                """,
                [physical_names],
            ).fetchall()
        return rows

    def column_exists(self, target: ResolvedTable, column: str) -> bool:
        database, schema, table = (
            (TEMP_CATALOG, TEMP_SCHEMA, target.physical_name) if isinstance(target, TempTable) else target.logical_name
        )
        rows = self._duck_conn.execute(
            """
            SELECT 1 FROM duckdb_columns()
            WHERE upper(database_name) = upper(?)
              AND upper(schema_name) = upper(?)
              AND table_name = ?
              AND column_name = ?
            LIMIT 1
            """,
            [database, schema, table, column],
        ).fetchall()
        return bool(rows)

    def delete_column_metadata(self, target: ResolvedTable, column: str) -> None:
        if isinstance(target, TempTable):
            self._duck_conn.execute(
                f"DELETE FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_COLUMNS_EXT_TABLE} "
                "WHERE temp_id = ? AND column_name = ?",
                [target.temp_id, column],
            )
            return

        self._duck_conn.execute(
            """
            DELETE FROM _fs_global._fs_information_schema._fs_columns_ext
            WHERE ext_table_catalog = ? AND ext_table_schema = ? AND ext_table_name = ? AND ext_column_name = ?
            """,
            [target.database, target.schema, target.table, column],
        )

    def rename_column_metadata(self, target: ResolvedTable, old: str, new: str) -> None:
        self.delete_column_metadata(target, new)
        if isinstance(target, TempTable):
            self._duck_conn.execute(
                f"""
                UPDATE {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_COLUMNS_EXT_TABLE}
                SET column_name = ?
                WHERE temp_id = ? AND column_name = ?
                """,
                [new, target.temp_id, old],
            )
            return

        self._duck_conn.execute(
            """
            UPDATE _fs_global._fs_information_schema._fs_columns_ext
            SET ext_column_name = ?
            WHERE ext_table_catalog = ? AND ext_table_schema = ? AND ext_table_name = ? AND ext_column_name = ?
            """,
            [new, target.database, target.schema, target.table, old],
        )

    def read_column_metadata(self, src: ResolvedTable) -> list[ColumnMetadata]:
        if isinstance(src, TempTable):
            if not self._initialized:
                return []
            rows = self._duck_conn.execute(
                f"""
                SELECT column_name, character_maximum_length, data_type
                FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_COLUMNS_EXT_TABLE}
                WHERE temp_id = ?
                """,
                [src.temp_id],
            ).fetchall()
        else:
            rows = self._duck_conn.execute(
                """
                SELECT ext_column_name, ext_character_maximum_length, ext_data_type
                FROM _fs_global._fs_information_schema._fs_columns_ext
                WHERE ext_table_catalog = ? AND ext_table_schema = ? AND ext_table_name = ?
                """,
                [src.database, src.schema, src.table],
            ).fetchall()

        return [ColumnMetadata(*row) for row in rows]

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
            for db, schema, tbl, temp_id, physical_name, owner_schema_oid, kind in orphans:
                self.remove_temp_table(
                    TempTable(db, schema, tbl, temp_id, physical_name, owner_schema_oid, kind=kind or "TABLE"),
                    drop_physical=kind is not None,
                )
        except duckdb.TransactionException:
            # Never interfere with an active or aborted transaction; stale rows are already
            # hidden from reads and views by the duckdb_schemas() OID join.
            pass


def _octet_length(column: ColumnMetadata) -> int | None:
    if column.character_maximum_length is None:
        return None
    return min(column.character_maximum_length * 4, MAX_VARCHAR_OCTET_LENGTH)
