"""DuckDB-backed persistence and catalog queries for permanent and temporary table metadata."""

from __future__ import annotations

from collections.abc import Collection, Sequence
from dataclasses import dataclass
from typing import Literal, NamedTuple

import duckdb
from duckdb import DuckDBPyConnection
from sqlglot import exp

from fakesnow import info_schema
from fakesnow.expr import decode_ident, sql_decode

TEMP_CATALOG = "temp"
TEMP_SCHEMA = "main"
TEMP_TABLE_PREFIX = "_fs_temp_tbl_"
TEMP_CATALOG_TABLE = "_fs_temp_tables"
TEMP_COLUMNS_EXT_TABLE = "_fs_temp_columns_ext"
TEMP_CONSTRAINTS_TABLE = "_fs_temp_constraints"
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
    PRIMARY KEY (temp_id, column_name)
);

CREATE TEMPORARY TABLE IF NOT EXISTS {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CONSTRAINTS_TABLE} (
    temp_id VARCHAR NOT NULL,
    constraint_id VARCHAR NOT NULL,
    constraint_type VARCHAR NOT NULL,
    column_name VARCHAR NOT NULL,
    position INTEGER NOT NULL,
    PRIMARY KEY (temp_id, constraint_id, column_name)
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
    column_name: str
    position: int
    # which constraint of the statement this column belongs to, so that two keys of the same type
    # stay apart: dropping a column of one of them must not take the other with it
    constraint_index: int = 0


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
    """Owns DuckDB metadata tables, overlay views, comments, text lengths, and load history."""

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
              AND schema_name != 'main'
            LIMIT 1
            """,
            [database, schema],
        ).fetchall()
        return int(rows[0][0]) if rows else None

    def permanent_relation_exists(self, database: str, schema: str, table: str) -> bool:
        rows = self._duck_conn.execute(
            """
            SELECT 1 FROM duckdb_tables()
            WHERE NOT temporary
              AND upper(database_name) = upper(?)
              AND upper(schema_name) = upper(?)
              AND table_name = ?
            UNION ALL
            SELECT 1 FROM duckdb_views()
            WHERE NOT temporary
              AND upper(database_name) = upper(?)
              AND upper(schema_name) = upper(?)
              AND view_name = ?
            LIMIT 1
            """,
            [database, schema, table, database, schema, table],
        ).fetchall()
        return bool(rows)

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
            f'SELECT 1 FROM "{target.database}"._fs_information_schema._fs_load_history '
            "WHERE FILE_NAME = ? AND TABLE_NAME = ? AND SCHEMA_NAME = ? LIMIT 1",
            [file_name, decode_ident(target.table), decode_ident(target.schema)],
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
            f'INSERT INTO "{target.database}"._fs_information_schema._fs_load_history '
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
        for meta_table in (TEMP_CATALOG_TABLE, TEMP_COLUMNS_EXT_TABLE, TEMP_CONSTRAINTS_TABLE, TEMP_LOAD_HISTORY_TABLE):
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

    def delete_permanent_constraints(self, target: PermanentTable) -> None:
        self._duck_conn.execute(
            """
            DELETE FROM _fs_global._fs_information_schema._fs_constraints
            WHERE ext_table_catalog = ? AND ext_table_schema = ? AND ext_table_name = ?
            """,
            [target.database, target.schema, target.table],
        )

    def rename_permanent_constraints(self, old: PermanentTable, new: PermanentTable) -> None:
        if old.logical_name == new.logical_name:
            return
        self.delete_permanent_constraints(new)
        self._duck_conn.execute(
            """
            UPDATE _fs_global._fs_information_schema._fs_constraints
            SET ext_table_catalog = ?, ext_table_schema = ?, ext_table_name = ?
            WHERE ext_table_catalog = ? AND ext_table_schema = ? AND ext_table_name = ?
            """,
            [new.database, new.schema, new.table, old.database, old.schema, old.table],
        )

    def write_constraints(self, target: ResolvedTable, constraints: Sequence[DeclaredConstraint]) -> None:
        """Record constraints declared on a table, which Snowflake records but does not enforce."""
        if not constraints:
            return
        ids = self._new_constraint_ids(target, constraints)
        if isinstance(target, TempTable):
            self.ensure_initialized()
            self._duck_conn.executemany(
                f"""
                INSERT INTO {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CONSTRAINTS_TABLE}
                    (temp_id, constraint_id, constraint_type, column_name, position)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (temp_id, constraint_id, column_name) DO NOTHING
                """,
                [
                    (target.temp_id, constraint_id, c.constraint_type, c.column_name, c.position)
                    for constraint_id, c in zip(ids, constraints, strict=True)
                ],
            )
            return
        self._duck_conn.executemany(
            """
            INSERT INTO _fs_global._fs_information_schema._fs_constraints
                (ext_table_catalog, ext_table_schema, ext_table_name, ext_constraint_id,
                 ext_constraint_type, ext_column_name, ext_position)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (ext_table_catalog, ext_table_schema, ext_table_name,
                         ext_constraint_id, ext_column_name) DO NOTHING
            """,
            [
                (
                    target.database,
                    target.schema,
                    target.table,
                    constraint_id,
                    c.constraint_type,
                    c.column_name,
                    c.position,
                )
                for constraint_id, c in zip(ids, constraints, strict=True)
            ],
        )

    def _new_constraint_ids(self, target: ResolvedTable, constraints: Sequence[DeclaredConstraint]) -> list[str]:
        """An id for each declared constraint, one the table does not already use."""
        taken = self._constraint_ids(target)
        base = len(taken)
        while True:
            ids = [f"{c.constraint_type}#{base + c.constraint_index}" for c in constraints]
            if not taken.intersection(ids):
                return ids
            base += 1

    def _constraint_ids(self, target: ResolvedTable) -> set[str]:
        if isinstance(target, TempTable):
            self.ensure_initialized()
            rows = self._duck_conn.execute(
                f"""
                SELECT DISTINCT constraint_id
                FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CONSTRAINTS_TABLE}
                WHERE temp_id = ?
                """,
                [target.temp_id],
            ).fetchall()
        else:
            rows = self._duck_conn.execute(
                """
                SELECT DISTINCT ext_constraint_id
                FROM _fs_global._fs_information_schema._fs_constraints
                WHERE ext_table_catalog = ? AND ext_table_schema = ? AND ext_table_name = ?
                """,
                [target.database, target.schema, target.table],
            ).fetchall()
        return {str(row[0]) for row in rows}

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
            [target.database, target.schema, target.table],
        ).fetchall()
        return bool(rows)

    def set_not_null(self, target: ResolvedTable, columns: Sequence[str]) -> None:
        """Make columns NOT NULL, which a primary key implies and Snowflake does enforce."""
        if isinstance(target, TempTable):
            self.ensure_initialized()
            table = f'{TEMP_CATALOG}.{TEMP_SCHEMA}."{target.physical_name}"'
        else:
            table = f'"{target.database}"."{target.schema}"."{target.table}"'
        for column in columns:
            self._duck_conn.execute(f'ALTER TABLE {table} ALTER COLUMN "{column}" SET NOT NULL')

    def rename_constraint_column(self, target: ResolvedTable, old_column: str, new_column: str) -> None:
        """Keep the recorded constraints naming the column after a rename."""
        if old_column == new_column:
            return
        if isinstance(target, TempTable):
            self.ensure_initialized()
            self._duck_conn.execute(
                f"""
                UPDATE {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CONSTRAINTS_TABLE}
                SET column_name = ?
                WHERE temp_id = ? AND column_name = ?
                """,
                [new_column, target.temp_id, old_column],
            )
            return
        self._duck_conn.execute(
            """
            UPDATE _fs_global._fs_information_schema._fs_constraints
            SET ext_column_name = ?
            WHERE ext_table_catalog = ? AND ext_table_schema = ? AND ext_table_name = ?
              AND ext_column_name = ?
            """,
            [new_column, target.database, target.schema, target.table, old_column],
        )

    def delete_constraint_columns(self, target: ResolvedTable, columns: Sequence[str]) -> None:
        """Forget the constraints that reference dropped columns.

        A constraint disappears with any of its columns, so a key over several columns loses all of
        them while a key over other columns keeps its own.
        """
        if not columns:
            return
        dropped = {column.upper() for column in columns}
        doomed = {
            constraint_id
            for constraint_id, _type, column, _position in self._constraint_rows(target)
            if column.upper() in dropped
        }
        self._delete_constraints(target, doomed)

    def _constraint_rows(self, target: ResolvedTable) -> list[tuple[str, str, str, int]]:
        if isinstance(target, TempTable):
            self.ensure_initialized()
            rows = self._duck_conn.execute(
                f"""
                SELECT constraint_id, constraint_type, column_name, position
                FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CONSTRAINTS_TABLE}
                WHERE temp_id = ?
                """,
                [target.temp_id],
            ).fetchall()
        else:
            rows = self._duck_conn.execute(
                """
                SELECT ext_constraint_id, ext_constraint_type, ext_column_name, ext_position
                FROM _fs_global._fs_information_schema._fs_constraints
                WHERE ext_table_catalog = ? AND ext_table_schema = ? AND ext_table_name = ?
                """,
                [target.database, target.schema, target.table],
            ).fetchall()
        return [
            (str(constraint_id), str(constraint_type), str(column), int(position))
            for constraint_id, constraint_type, column, position in rows
        ]

    def _delete_constraints(self, target: ResolvedTable, constraint_ids: Collection[str]) -> None:
        if not constraint_ids:
            return
        if isinstance(target, TempTable):
            self._duck_conn.executemany(
                f"""
                DELETE FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CONSTRAINTS_TABLE}
                WHERE temp_id = ? AND constraint_id = ?
                """,
                [(target.temp_id, constraint_id) for constraint_id in constraint_ids],
            )
            return
        self._duck_conn.executemany(
            """
            DELETE FROM _fs_global._fs_information_schema._fs_constraints
            WHERE ext_table_catalog = ? AND ext_table_schema = ? AND ext_table_name = ?
              AND ext_constraint_id = ?
            """,
            [(target.database, target.schema, target.table, constraint_id) for constraint_id in constraint_ids],
        )

    def reset_permanent_table(self, target: PermanentTable) -> None:
        self.delete_permanent_column_ext(target)
        self.delete_permanent_constraints(target)
        # A newly created table object has no load history.
        self._duck_conn.execute(
            f'DELETE FROM "{target.database}"._fs_information_schema._fs_load_history '
            "WHERE SCHEMA_NAME = ? AND TABLE_NAME = ?",
            [decode_ident(target.schema), decode_ident(target.table)],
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

    def write_text_lengths(self, target: ResolvedTable, lengths: Sequence[tuple[str, int]]) -> None:
        if isinstance(target, TempTable):
            self._duck_conn.executemany(
                f"""
                INSERT INTO {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_COLUMNS_EXT_TABLE}
                    (temp_id, column_name, character_maximum_length, character_octet_length)
                VALUES (?, ?, ?, ?)
                ON CONFLICT (temp_id, column_name)
                DO UPDATE SET
                    character_maximum_length = excluded.character_maximum_length,
                    character_octet_length = excluded.character_octet_length
                """,
                [
                    (target.temp_id, col_name, size, min(size * 4, MAX_VARCHAR_OCTET_LENGTH))
                    for col_name, size in lengths
                ],
            )
            return

        self._duck_conn.executemany(
            """
            INSERT INTO _fs_global._fs_information_schema._fs_columns_ext
                (ext_table_catalog, ext_table_schema, ext_table_name, ext_column_name,
                 ext_character_maximum_length, ext_character_octet_length)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT (ext_table_catalog, ext_table_schema, ext_table_name, ext_column_name)
            DO UPDATE SET
                ext_character_maximum_length = excluded.ext_character_maximum_length,
                ext_character_octet_length = excluded.ext_character_octet_length
            """,
            [
                (target.database, target.schema, target.table, col_name, size, min(size * 4, MAX_VARCHAR_OCTET_LENGTH))
                for col_name, size in lengths
            ],
        )

    def read_text_lengths(self, src: ResolvedTable) -> list[tuple[str, int]]:
        if isinstance(src, TempTable):
            if not self._initialized:
                return []
            rows = self._duck_conn.execute(
                f"""
                SELECT column_name, character_maximum_length
                FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_COLUMNS_EXT_TABLE}
                WHERE temp_id = ? AND character_maximum_length IS NOT NULL
                """,
                [src.temp_id],
            ).fetchall()
        else:
            rows = self._duck_conn.execute(
                """
                SELECT ext_column_name, ext_character_maximum_length
                FROM _fs_global._fs_information_schema._fs_columns_ext
                WHERE ext_table_catalog = ? AND ext_table_schema = ? AND ext_table_name = ?
                  AND ext_character_maximum_length IS NOT NULL
                """,
                [src.database, src.schema, src.table],
            ).fetchall()

        return [(str(col), int(size)) for col, size in rows]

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


def permanent_constraints_sql(catalog: str, schema: str, table: str) -> str:
    """SQL selecting (col, pk, uq) for the constraints declared on a permanent table."""
    return f"""
    SELECT
        {sql_decode("ext_column_name")} AS col,
        bool_or(ext_constraint_type = 'PRIMARY KEY') AS pk,
        bool_or(ext_constraint_type = 'UNIQUE') AS uq
    FROM _fs_global._fs_information_schema._fs_constraints
    WHERE ext_table_catalog = {exp.Literal.string(catalog).sql(dialect="duckdb")}
      AND ext_table_schema = {exp.Literal.string(schema).sql(dialect="duckdb")}
      AND ext_table_name = {exp.Literal.string(table).sql(dialect="duckdb")}
    GROUP BY col
    """


def temp_constraints_sql(temp_id: str) -> str:
    """SQL selecting (col, pk, uq) for the constraints declared on a temporary table."""
    return f"""
    SELECT
        {sql_decode("column_name")} AS col,
        bool_or(constraint_type = 'PRIMARY KEY') AS pk,
        bool_or(constraint_type = 'UNIQUE') AS uq
    FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CONSTRAINTS_TABLE}
    WHERE temp_id = {exp.Literal.string(temp_id).sql(dialect="duckdb")}
    GROUP BY col
    """
