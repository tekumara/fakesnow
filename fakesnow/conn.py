from __future__ import annotations

import os
from collections.abc import Iterable
from pathlib import Path
from types import TracebackType
from typing import Any, Self

import duckdb
import snowflake.connector
from duckdb import DuckDBPyConnection
from snowflake.connector.cursor import DictCursor, SnowflakeCursor
from sqlglot import exp

import fakesnow.info_schema as info_schema
import fakesnow.macros as macros
from fakesnow.catalog_store import SCHEMA_NAME, fold_case_sql
from fakesnow.cursor import CachedQueryResult, FakeSnowflakeCursor
from fakesnow.dialect import parse
from fakesnow.expr import normalise_ident
from fakesnow.session_catalog import SessionCatalog
from fakesnow.transforms.stage import TableStages
from fakesnow.variables import Variables


class FakeSnowflakeConnection:
    def __init__(
        self,
        duck_conn: DuckDBPyConnection,
        results_cache: dict[str, CachedQueryResult],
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
        # resolve database and schema as snowflake does identifiers: upper case unless quoted, so
        # they appear as upper-cased in information_schema, and a quoted name keeps its case.
        self.database = database and normalise_ident(database)
        self._schema = schema and normalise_ident(schema)
        if self._schema == "INFORMATION_SCHEMA":
            self._schema = "_FS_INFORMATION_SCHEMA"

        self.database_set = False
        self.schema_set = False
        self.db_path = Path(db_path) if db_path else None
        self.nop_regexes = nop_regexes
        self._paramstyle = kwargs.get("paramstyle", snowflake.connector.paramstyle)
        self.variables = Variables()
        self.catalog = SessionCatalog(duck_conn)
        self.table_stages = TableStages(duck_conn, self.catalog)
        self.results_cache = results_cache
        self._autocommit = kwargs.get("autocommit", True)
        self._in_transaction = False

        # Snowflake only uses a database or schema named exactly as given. DuckDB matches these names
        # regardless of case, so one that exists under another case can't be created alongside it, and
        # the session is left without it, as it would be in Snowflake.
        database_exists = bool(self.database and self._catalog_has(self.database))
        if create_database and self.database and not self._catalog_has(self.database, ignore_case=True):
            if self.db_path:
                # raise a helpful error message when directory doesn't exist so users don't think
                # they have to create the database themselves
                if not os.path.isdir(self.db_path):
                    raise NotADirectoryError(f"No such directory: '{self.db_path}'. Please ensure db_path exists.")
                db_file = f"{self.db_path / self.database}.db"
            else:
                db_file = ":memory:"

            # creates db file if it doesn't exist
            duck_conn.execute(f"ATTACH DATABASE {_quote_literal(db_file)} AS {_quote_ident(self.database)}")
            duck_conn.execute(info_schema.per_db_creation_sql(self.database))
            duck_conn.execute(macros.creation_sql(self.database))
            database_exists = True

        schema_exists = bool(database_exists and self._schema and self._catalog_has(self.database, self._schema))
        if (
            create_schema
            and database_exists
            and self.database
            and self._schema
            and not self._catalog_has(self.database, self._schema, ignore_case=True)
        ):
            try:
                duck_conn.execute(f"CREATE SCHEMA {_quote_ident(self.database)}.{_quote_ident(self._schema)}")
                schema_exists = True
            except duckdb.CatalogException as e:
                # eg: "information_schema", which DuckDB resolves to its own
                if "already exists" not in str(e):
                    raise

        # set database and schema if both exist
        if schema_exists and self.database and self._schema:
            path = f"{_quote_ident(self.database)}.{_quote_ident(self._schema)}"
            duck_conn.execute(f"SET schema={_quote_literal(path)}")
            self.database_set = True
            self.schema_set = True
        # set database if only that exists
        elif database_exists and self.database:
            duck_conn.execute(f"SET schema={_quote_literal(f'{_quote_ident(self.database)}.main')}")
            self.database_set = True

    def _catalog_has(self, database: str | None, schema: str | None = None, *, ignore_case: bool = False) -> bool:
        """Whether a database, or a schema in it, exists under exactly this name, or any case if ignore_case."""
        # fakesnow's information schema is stored in lower case, and stands in for Snowflake's upper case one
        ignore_case = ignore_case or schema == "_FS_INFORMATION_SCHEMA"

        def compare(column: str) -> str:
            return f"{fold_case_sql(column)} = {fold_case_sql('?')}" if ignore_case else f"{column} = ?"

        sql = f"select 1 from duckdb_schemas() where {compare('database_name')}"
        if schema is not None:
            sql += f" and {compare(SCHEMA_NAME)}"
        return bool(self._duck_conn.execute(sql, [database] if schema is None else [database, schema]).fetchall())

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
    def schema(self) -> str | None:
        return "INFORMATION_SCHEMA" if self._schema == "_FS_INFORMATION_SCHEMA" else self._schema


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _quote_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"
