from __future__ import annotations

import os
from collections.abc import Iterable
from pathlib import Path
from types import TracebackType
from typing import Any, Self

import snowflake.connector
from duckdb import DuckDBPyConnection
from snowflake.connector.cursor import DictCursor, SnowflakeCursor
from sqlglot import exp

import fakesnow.info_schema as info_schema
from fakesnow.cursor import FakeSnowflakeCursor
from fakesnow.dialect import parse
from fakesnow.expr import decode_ident, encode_ident, normalise_ident
from fakesnow.session_catalog import SessionCatalog
from fakesnow.storage import StageStorage
from fakesnow.transforms.stage import TableStages
from fakesnow.types import QueryResult
from fakesnow.variables import Variables


class FakeSnowflakeConnection:
    def __init__(
        self,
        duck_conn: DuckDBPyConnection,
        results_cache: dict[str, QueryResult],
        storage: StageStorage,
        database: str | None = None,
        schema: str | None = None,
        create_database: bool = True,
        create_schema: bool = True,
        db_path: str | os.PathLike | None = None,
        nop_regexes: list[str] | None = None,
        *args: Any,
        **kwargs: Any,
    ):
        self._duck_conn = duck_conn
        self._is_closed = False
        # upper case database and schema like snowflake unquoted identifiers
        # so they appear as upper-cased in information_schema
        # catalog and schema names are not actually case-sensitive in duckdb even though
        # they are as cased in information_schema.schemata, so when selecting from
        # information_schema.schemata below we use upper-case to match any existing duckdb
        # catalog or schemas like "information_schema"
        self._database = database and encode_ident(normalise_ident(database))
        self._schema = schema and (
            "_FS_INFORMATION_SCHEMA"
            if normalise_ident(schema) == "INFORMATION_SCHEMA"
            else encode_ident(normalise_ident(schema))
        )

        self.database_set = False
        self.schema_set = False
        self.db_path = Path(db_path) if db_path else None
        self.nop_regexes = nop_regexes
        self._paramstyle = kwargs.get("paramstyle", snowflake.connector.paramstyle)
        self.variables = Variables()
        self.catalog = SessionCatalog(duck_conn)
        self.table_stages = TableStages(duck_conn, self.catalog)
        self.results_cache = results_cache
        self.storage = storage
        self._autocommit = kwargs.get("autocommit", True)
        self._in_transaction = False

        # create database if needed
        if (
            create_database
            and self._database
            and not duck_conn.execute(
                f"""select * from information_schema.schemata
                where upper(catalog_name) = '{self._database}'"""
            ).fetchall()
        ):
            if self.db_path:
                # raise a helpful error message when directory doesn't exist so users don't think
                # they have to create the database themselves
                if not os.path.isdir(self.db_path):
                    raise NotADirectoryError(f"No such directory: '{self.db_path}'. Please ensure db_path exists.")
                db_file = f"{self.db_path / self._database}.db"
            else:
                db_file = ":memory:"

            # creates db file if it doesn't exist
            duck_conn.execute(f"ATTACH DATABASE '{db_file}' AS \"{self._database}\"")
            self._init_database(self._database)

        # create schema if needed
        if (
            create_schema
            and self._database
            and self._schema
            and not duck_conn.execute(
                f"""select * from information_schema.schemata
                where upper(catalog_name) = '{self._database}' and upper(schema_name) = '{self._schema}'"""
            ).fetchall()
        ):
            duck_conn.execute(f'CREATE SCHEMA "{self._database}"."{self._schema}"')

        # set database and schema if both exist
        if (
            self._database
            and self._schema
            and duck_conn.execute(
                f"""select * from information_schema.schemata
                where upper(catalog_name) = '{self._database}'
                  and upper(schema_name) = '{self._schema}'
                  and schema_name != 'main'"""
            ).fetchall()
        ):
            duck_conn.execute(f"SET schema='{self._database}.{self._schema}'")
            self.database_set = True
            self.schema_set = True
        # set database if only that exists
        elif (
            self._database
            and duck_conn.execute(
                f"""select * from information_schema.schemata
                where upper(catalog_name) = '{self._database}'"""
            ).fetchall()
        ):
            duck_conn.execute(f"SET schema='{self._database}.main'")
            self.database_set = True

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        if not self._autocommit:
            if exc_tb is None:
                self.commit()
            else:
                self.rollback()

        self.close()

    def autocommit(self, mode: bool) -> None:
        # see https://docs.snowflake.com/en/sql-reference/transactions#autocommit
        if not self._autocommit:
            self._duck_conn.commit()
            self._in_transaction = False

        self._autocommit = mode

    def close(self, retry: bool = True) -> None:
        self._duck_conn.close()
        self._is_closed = True

    def commit(self) -> None:
        self.cursor().execute("COMMIT")

    def cursor(self, cursor_class: type[SnowflakeCursor] = SnowflakeCursor) -> FakeSnowflakeCursor:
        # TODO: use duck_conn cursor for thread-safety
        return FakeSnowflakeCursor(conn=self, duck_conn=self._duck_conn, use_dict_result=cursor_class == DictCursor)

    def execute_string(
        self,
        sql_text: str,
        remove_comments: bool = False,
        return_cursors: bool = True,
        cursor_class: type[SnowflakeCursor] = SnowflakeCursor,
        **kwargs: dict[str, Any],
    ) -> Iterable[FakeSnowflakeCursor]:
        cursors = [
            self.cursor(cursor_class).execute(e.sql(dialect="snowflake"))
            for e in parse(sql_text)
            if e and not isinstance(e, exp.Semicolon)  # ignore comments
        ]
        return cursors if return_cursors else []

    def is_closed(self) -> bool:
        return self._is_closed

    def rollback(self) -> None:
        self.cursor().execute("ROLLBACK")

    @property
    def database(self) -> str | None:
        return decode_ident(self._database) if self._database else None

    @property
    def schema(self) -> str | None:
        if self._schema == "_FS_INFORMATION_SCHEMA":
            return "INFORMATION_SCHEMA"
        return decode_ident(self._schema) if self._schema else None

    def _has_schema(self, database: str, schema: str) -> bool:
        return bool(
            self._duck_conn.execute(
                "SELECT 1 FROM information_schema.schemata WHERE catalog_name = ? AND schema_name = ?",
                [database, schema],
            ).fetchone()
        )

    def _init_database(self, database: str) -> None:
        if not self._has_schema(database, "_fs_information_schema"):
            self._duck_conn.execute(f'CREATE SCHEMA "{database}"."PUBLIC"')
        self._duck_conn.execute(info_schema.per_db_creation_sql(database))

    def _reset_schema(self) -> None:
        """Select PUBLIC in the current database if it exists, otherwise unset the current schema."""
        assert self._database is not None
        has_public = self._has_schema(self._database, "PUBLIC")
        self._duck_conn.execute(f"SET schema='{self._database}.{'PUBLIC' if has_public else 'main'}'")
        self._schema = "PUBLIC" if has_public else None
        self.schema_set = has_public

    @property
    def _logical_schema(self) -> str | None:
        """DuckDB-encoded current schema, with _FS_INFORMATION_SCHEMA mapped back to INFORMATION_SCHEMA."""
        return "INFORMATION_SCHEMA" if self._schema == "_FS_INFORMATION_SCHEMA" else self._schema
