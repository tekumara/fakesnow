"""Core protocol-agnostic Snowflake execution engine (FakeSnow instance and Session)."""

from __future__ import annotations

import os
import re
import sys
import threading
import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import duckdb
import pyarrow as pa
import snowflake.connector.errors
from duckdb import DuckDBPyConnection, DuckDBPyRelation
from sqlglot import Expr, exp
from sqlglot.errors import ParseError

import fakesnow.checks as checks
import fakesnow.expr as expr
import fakesnow.info_schema as info_schema
import fakesnow.macros as macros
import fakesnow.transforms as transforms
from fakesnow import logger
from fakesnow.copy_into import copy_into
from fakesnow.dialect import parse_one, statement_type_of, syntax_error
from fakesnow.params import MutableParams
from fakesnow.session_catalog import SessionCatalog
from fakesnow.storage import StageStorage
from fakesnow.transforms import show, stage
from fakesnow.transforms.merge import operations as merge_operations
from fakesnow.types import Column, DescribeResult, QueryResult, SnowflakeType, StatementType, UploadSpec
from fakesnow.variables import Variables
from fakesnow.wire.codec import describe_rows_to_columns

if TYPE_CHECKING:
    import pandas as pd

GLOBAL_DATABASE_NAME = "_fs_global"

_STATUS_COLUMNS: tuple[Column, ...] = (Column("status", SnowflakeType.text()),)
_INSERT_COLUMNS: tuple[Column, ...] = (Column("number of rows inserted", SnowflakeType.fixed()),)
_UPDATE_COLUMNS: tuple[Column, ...] = (
    Column("number of rows updated", SnowflakeType.fixed()),
    Column("number of multi-joined rows updated", SnowflakeType.fixed()),
)
_DELETE_COLUMNS: tuple[Column, ...] = (Column("number of rows deleted", SnowflakeType.fixed()),)
_PUT_COLUMNS: tuple[Column, ...] = (
    Column("source", SnowflakeType.text()),
    Column("target", SnowflakeType.text()),
    Column("source_size", SnowflakeType.fixed()),
    Column("target_size", SnowflakeType.fixed()),
    Column("source_compression", SnowflakeType.text()),
    Column("target_compression", SnowflakeType.text()),
    Column("status", SnowflakeType.text()),
    Column("message", SnowflakeType.text()),
)

_DESCRIBE_COLUMNS: dict[type[Expr], tuple[Column, ...]] = {
    exp.Create: _STATUS_COLUMNS,
    exp.Drop: _STATUS_COLUMNS,
    exp.Alter: _STATUS_COLUMNS,
    exp.TruncateTable: _STATUS_COLUMNS,
    exp.Insert: _INSERT_COLUMNS,
    exp.Update: _UPDATE_COLUMNS,
    exp.Delete: _DELETE_COLUMNS,
}


class FakeSnow:
    """Owns a shared DuckDB database instance, result cache, and stage storage."""

    def __init__(
        self,
        create_database_on_connect: bool = True,
        create_schema_on_connect: bool = True,
        db_path: str | os.PathLike | None = None,
        nop_regexes: list[str] | None = None,
    ) -> None:
        self.create_database_on_connect = create_database_on_connect
        self.create_schema_on_connect = create_schema_on_connect
        self.db_path = db_path
        self.nop_regexes = nop_regexes

        self.results_cache: dict[str, QueryResult] = {}
        self.storage = StageStorage()
        # Connection setup can create shared databases and schemas. Serialize the
        # existence checks and creation so concurrent connections cannot race.
        self._connect_lock = threading.Lock()
        self.duck_conn = duckdb.connect(
            database=":memory:",
            config={
                # Snowflake keeps a transaction active when a statement in it fails, see
                # https://docs.snowflake.com/en/sql-reference/transactions#failed-statements-within-a-transaction
                # so like DuckDB 1.x don't abort the transaction on parser, binder or catalog errors.
                "default_transaction_invalidation_policy": "SYNTACTIC_ERRORS_DO_NOT_INVALIDATE",
            },
        )

        # create a "global" database for storing objects which span databases.
        self.duck_conn.execute(f"ATTACH IF NOT EXISTS ':memory:' AS {GLOBAL_DATABASE_NAME}")
        # create the info schema extensions, show views, and internal macros
        self.duck_conn.execute(info_schema.fs_global_creation_sql())
        self.duck_conn.execute(show.fs_global_creation_sql())
        self.duck_conn.execute(macros.fs_global_creation_sql())

        # use UTC instead of local time zone for consistent testing
        self.duck_conn.execute("SET GLOBAL TimeZone = 'UTC'")

    def open_session(
        self,
        database: str | None = None,
        schema: str | None = None,
        *,
        nop_regexes: list[str] | None = None,
        autocommit: bool = True,
    ) -> Session:
        """Open an isolated session backed by its own DuckDB cursor."""
        with self._connect_lock:
            return Session(
                self.duck_conn.cursor(),
                self.results_cache,
                self.storage,
                database=database,
                schema=schema,
                create_database=self.create_database_on_connect,
                create_schema=self.create_schema_on_connect,
                db_path=self.db_path,
                nop_regexes=nop_regexes or self.nop_regexes,
                autocommit=autocommit,
            )

    def close(self) -> None:
        self.duck_conn.close()
        self.storage.close()


class Session:
    """Protocol-agnostic Snowflake session: owns namespace, transactions, catalog, and SQL execution."""

    def __init__(
        self,
        duck_conn: DuckDBPyConnection,
        results_cache: dict[str, QueryResult],
        storage: StageStorage,
        *,
        database: str | None = None,
        schema: str | None = None,
        create_database: bool = True,
        create_schema: bool = True,
        db_path: str | os.PathLike | None = None,
        nop_regexes: list[str] | None = None,
        autocommit: bool = True,
    ) -> None:
        self._duck_conn = duck_conn
        self._is_closed = False
        self._database = database and expr.encode_ident(expr.normalise_ident(database))
        self._schema = schema and (
            "_FS_INFORMATION_SCHEMA"
            if expr.normalise_ident(schema) == "INFORMATION_SCHEMA"
            else expr.encode_ident(expr.normalise_ident(schema))
        )

        self.database_set = False
        self.schema_set = False
        self.db_path = Path(db_path) if db_path else None
        self.nop_regexes = nop_regexes
        self.variables = Variables()
        self.catalog = SessionCatalog(duck_conn)
        self.table_stages = stage.TableStages(duck_conn, self.catalog)
        self.results_cache = results_cache
        self.storage = storage
        self._autocommit = autocommit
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
                if not os.path.isdir(self.db_path):
                    raise NotADirectoryError(f"No such directory: '{self.db_path}'. Please ensure db_path exists.")
                db_file = f"{self.db_path / self._database}.db"
            else:
                db_file = ":memory:"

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
        elif (
            self._database
            and duck_conn.execute(
                f"""select * from information_schema.schemata
                where upper(catalog_name) = '{self._database}'"""
            ).fetchall()
        ):
            duck_conn.execute(f"SET schema='{self._database}.main'")
            self.database_set = True

    @property
    def database(self) -> str | None:
        return expr.decode_ident(self._database) if self._database else None

    @property
    def schema(self) -> str | None:
        if self._schema == "_FS_INFORMATION_SCHEMA":
            return "INFORMATION_SCHEMA"
        return expr.decode_ident(self._schema) if self._schema else None

    @property
    def autocommit_enabled(self) -> bool:
        return self._autocommit

    @property
    def _logical_schema(self) -> str | None:
        return "INFORMATION_SCHEMA" if self._schema == "_FS_INFORMATION_SCHEMA" else self._schema

    def set_autocommit(self, mode: bool) -> None:
        if not self._autocommit:
            self._duck_conn.commit()
            self._in_transaction = False
        self._autocommit = mode

    def commit(self) -> QueryResult:
        res = self.execute("COMMIT")
        assert isinstance(res, QueryResult)
        return res

    def rollback(self) -> QueryResult:
        res = self.execute("ROLLBACK")
        assert isinstance(res, QueryResult)
        return res

    def close(self) -> None:
        self._duck_conn.close()
        self._is_closed = True

    def is_closed(self) -> bool:
        return self._is_closed

    def interrupt(self) -> None:
        self._duck_conn.interrupt()

    def get_result(self, sfqid: str) -> QueryResult | None:
        return self.results_cache.get(sfqid)

    def has_result(self, sfqid: str) -> bool:
        return sfqid in self.results_cache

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
        assert self._database is not None
        has_public = self._has_schema(self._database, "PUBLIC")
        self._duck_conn.execute(f"SET schema='{self._database}.{'PUBLIC' if has_public else 'main'}'")
        self._schema = "PUBLIC" if has_public else None
        self.schema_set = has_public

    def describe(self, command: str) -> DescribeResult:
        """Describe a statement without executing it when possible (Snowflake describeOnly)."""
        expression = parse_one(command)
        stmt_type = statement_type_of(expression)
        num_binds = len(list(expression.find_all(exp.Placeholder)))
        array_bind_supported = stmt_type == StatementType.INSERT

        if cols := _DESCRIBE_COLUMNS.get(type(expression)):
            return DescribeResult(
                sfqid=str(uuid.uuid4()),
                statement_type=stmt_type,
                columns=cols,
                num_binds=num_binds,
                array_bind_supported=array_bind_supported,
            )
        if isinstance(expression, exp.Merge):
            cols = tuple(
                Column(f"number of rows {op}", SnowflakeType.fixed())
                for op, indices in merge_operations(expression).items()
                if indices
            )
            return DescribeResult(
                sfqid=str(uuid.uuid4()),
                statement_type=stmt_type,
                columns=cols,
                num_binds=num_binds,
                array_bind_supported=array_bind_supported,
            )
        if isinstance(expression, exp.Select):
            describe = expression.transform(lambda e: exp.Null() if isinstance(e, exp.Placeholder) else e).sql(
                dialect="snowflake"
            )
            res = self.execute(f"DESCRIBE {describe}")
            assert isinstance(res, QueryResult)
            rows = list(zip(*(col.to_pylist() for col in res.table.columns), strict=True))
            return DescribeResult(
                sfqid=res.sfqid,
                statement_type=stmt_type,
                columns=describe_rows_to_columns(rows),
                num_binds=num_binds,
                array_bind_supported=array_bind_supported,
            )
        return DescribeResult(
            sfqid=None,
            statement_type=stmt_type,
            columns=None,
            num_binds=num_binds,
            array_bind_supported=array_bind_supported,
        )

    def describe_query(self, command: str, params: Sequence[Any] | dict[Any, Any] | None = None) -> tuple[Column, ...]:
        """Describe a query's result columns via DESCRIBE (DB-API cursor.describe)."""
        res = self.execute(f"DESCRIBE {command}", params)
        assert isinstance(res, QueryResult)
        rows = list(zip(*(col.to_pylist() for col in res.table.columns), strict=True))
        return describe_rows_to_columns(rows)

    def execute(
        self,
        command: str,
        params: Sequence[Any] | dict[Any, Any] | None = None,
    ) -> QueryResult | UploadSpec:
        """Execute a single Snowflake SQL statement with already-decoded bindings."""
        try:
            if os.environ.get("FAKESNOW_DEBUG") == "snowflake":
                print(f"{command};params={params}" if params else f"{command};", file=sys.stderr)

            command = self.variables.inline_variables(command)
            mutable_params: MutableParams | None = (
                list(params) if params is not None and not isinstance(params, (list, dict)) else params
            )

            if self.nop_regexes and any(re.match(p, command, re.IGNORECASE) for p in self.nop_regexes):
                return self._cache(QueryResult.status(statement_type=StatementType.UNKNOWN))

            expression = parse_one(command)
            stmt_type = statement_type_of(expression)
            self._check_db_and_schema(expression)

            last_result: QueryResult | None = None
            last_transformed: Expr | None = None
            for statement in self._transform_explode(expression):
                transformed = self._transform(statement, mutable_params)
                last_transformed = transformed
                last_result = self._execute_transformed(
                    transformed,
                    mutable_params if transformed.find(exp.Placeholder) else None,
                    statement_type=stmt_type,
                )

            assert last_result is not None and last_transformed is not None
            if put_stage_data := last_transformed.args.get("put_stage_data"):
                return UploadSpec(
                    sfqid=last_result.sfqid,
                    stage_name=put_stage_data["stage_name"],
                    directory=put_stage_data["directory"],
                    stage_path=put_stage_data["stage_path"],
                    source=put_stage_data["source"],
                    auto_compress=put_stage_data["auto_compress"],
                )
            return last_result
        except duckdb.InvalidInputException as e:
            message = str(e)
            if "Values were not provided for the following parameters:" not in message:
                raise
            raise snowflake.connector.errors.ProgrammingError(msg=message, errno=2049, sqlstate="42601") from None
        except ParseError as e:
            raise syntax_error(e) from None
        except NotImplementedError as e:
            msg = f"{e} not implemented. Please raise an issue via https://github.com/tekumara/fakesnow/issues/new"
            raise snowflake.connector.errors.ProgrammingError(msg=msg, errno=9999, sqlstate="99999") from e

    def execute_batch(
        self,
        command: str,
        rows: Sequence[Any],
        *,
        aggregate_all_dml: bool = True,
    ) -> tuple[QueryResult | None, int | None]:
        """Execute a statement across a sequence of parameter sets.

        When aggregate_all_dml is True (server array bindings), DML counts are combined into
        one cached QueryResult. When False (in-process DB-API), only INSERT/MULTI_INSERT are
        combined into one QueryResult; other DML retains the last statement's result while
        returning the total affected rowcount separately.
        """
        batch_counts: list[int] | None = None
        affected_count: int | None = None
        last_result: QueryResult | None = None

        for p in rows:
            outcome = self.execute(command, p)
            if isinstance(outcome, UploadSpec):
                outcome = self.complete_local_put(outcome)
            last_result = outcome

            if outcome.statement_type.is_dml:
                affected_count = (affected_count or 0) + outcome.rowcount
                if aggregate_all_dml or outcome.statement_type in {StatementType.INSERT, StatementType.MULTI_INSERT}:
                    counts = [int(cast(pa.Scalar, column[0]).as_py()) for column in outcome.table.columns]
                    batch_counts = (
                        counts
                        if batch_counts is None
                        else [total + count for total, count in zip(batch_counts, counts, strict=True)]
                    )

        if batch_counts is not None:
            assert last_result is not None and affected_count is not None
            table = pa.Table.from_arrays(
                [
                    pa.array([count], type=column.type)
                    for count, column in zip(batch_counts, last_result.table.columns, strict=True)
                ],
                schema=last_result.table.schema,
            )
            combined = self._cache(
                QueryResult(
                    sfqid=last_result.sfqid,
                    statement_type=last_result.statement_type,
                    columns=last_result.columns,
                    table=table,
                    rowcount=affected_count,
                    transformed=last_result.transformed,
                    is_batch=aggregate_all_dml,
                )
            )
            return combined, affected_count

        return last_result, affected_count

    def complete_local_put(self, spec: UploadSpec) -> QueryResult:
        """Perform a local filesystem PUT upload and cache its result (marked as a PUT result)."""
        uploaded = self.storage.upload_file(spec.source, spec.directory, auto_compress=spec.auto_compress)
        row = tuple(uploaded[col.name] for col in _PUT_COLUMNS)
        return self._cache(
            QueryResult.from_rows(
                _PUT_COLUMNS,
                (row,),
                sfqid=spec.sfqid,
                statement_type=StatementType.UNKNOWN,
                is_put=True,
            )
        )

    def insert_dataframe(self, table_sql: str, escaped_cols: str, df: pd.DataFrame) -> int:
        """Register a DataFrame on this session's DuckDB connection and insert it into table_sql."""
        df_view = f"_FS_DF_{uuid.uuid4().hex.upper()}"
        self._duck_conn.register(df_view, df)
        try:
            outcome = self.execute(f"INSERT INTO {table_sql}({escaped_cols}) SELECT * FROM temp.main.{df_view}")
            assert isinstance(outcome, QueryResult)
            return outcome.rowcount
        finally:
            self._duck_conn.unregister(df_view)

    def _cache(self, result: QueryResult) -> QueryResult:
        self.results_cache[result.sfqid] = result
        return result

    def _check_db_and_schema(self, expression: Expr) -> None:
        no_database, no_schema = checks.is_unqualified_table_expression(expression)

        if no_database and not self.database_set:
            cmd = expr.key_command(expression)
            raise snowflake.connector.errors.ProgrammingError(
                msg=f"Cannot perform {cmd}. This session does not have a current database. Call 'USE DATABASE', or use a qualified name.",  # noqa: E501
                errno=90105,
                sqlstate="22000",
            )
        if no_schema and not self.schema_set:
            cmd = expr.key_command(expression)
            raise snowflake.connector.errors.ProgrammingError(
                msg=f"Cannot perform {cmd}. This session does not have a current schema. Call 'USE SCHEMA', or use a qualified name.",  # noqa: E501
                errno=90106,
                sqlstate="22000",
            )

    def _transform(self, expression: Expr, params: MutableParams | None) -> Expr:
        return (
            expression.transform(lambda e: transforms.identifier(e, params), copy=False)
            .transform(transforms.upper_case_unquoted_identifiers, copy=False)
            .transform(transforms.alter_session, copy=False)
            .transform(transforms.update_variables, variables=self.variables, copy=False)
            .transform(transforms.current_version, copy=False)
            .transform(transforms.current_database_schema, copy=False)
            .transform(transforms.set_schema, current_database=self._database, copy=False)
            .transform(transforms.create_database, db_path=self.db_path, copy=False)
            .transform(transforms.extract_comment_on_columns, copy=False)
            .transform(transforms.information_schema_fs, copy=False)
            .transform(transforms.information_schema_databases, current_schema=self.schema, copy=False)
            .transform(transforms.drop_schema_cascade, copy=False)
            .transform(transforms.tag, copy=False)
            .transform(transforms.semi_structured_types, copy=False)
            .transform(transforms.try_parse_json, copy=False)
            .transform(transforms.split, copy=False)
            # NOTE: trim_cast_varchar must be before json_extract_cast_as_varchar
            .transform(transforms.trim_cast_varchar, copy=False)
            # indices_to_json_extract must be before regex_substr
            .transform(transforms.indices_to_json_extract, copy=False)
            .transform(transforms.json_extract_cast_as_varchar, copy=False)
            .transform(transforms.json_extract_cased_as_varchar, copy=False)
            .transform(transforms.json_extract_precedence, copy=False)
            .transform(transforms.flatten_value_cast_as_varchar, copy=False)
            .transform(transforms.flatten, copy=False)
            .transform(transforms.regex_replace, copy=False)
            .transform(transforms.regex_substr, copy=False)
            .transform(transforms.result_scan, copy=False)
            .transform(transforms.sequence_nextval, copy=False)
            .transform(transforms.values_columns, copy=False)
            .transform(transforms.to_date, copy=False)
            .transform(transforms.to_char_tz_offset, copy=False)
            .transform(transforms.timestamp_offsets, copy=False)
            .transform(transforms.to_decimal, copy=False)
            .transform(transforms.to_timestamp, copy=False)
            .transform(transforms.to_variant, copy=False)
            .transform(transforms.object_construct, copy=False)
            .transform(transforms.timestamp_ntz, copy=False)
            .transform(transforms.float_to_double, copy=False)
            .transform(transforms.integer_precision, copy=False)
            .transform(transforms.sample, copy=False)
            .transform(transforms.array_size, copy=False)
            .transform(transforms.random, copy=False)
            .transform(transforms.array_agg_within_group, copy=False)
            .transform(transforms.array_agg, copy=False)
            .transform(transforms.object_agg, copy=False)
            .transform(transforms.array_construct_etc, copy=False)
            .transform(transforms.array_flatten, copy=False)
            .transform(transforms.dateadd_date_cast, copy=False)
            .transform(transforms.date_trunc_date, copy=False)
            .transform(transforms.dateadd_string_literal_timestamp_cast, copy=False)
            .transform(transforms.datediff_string_literal_timestamp_cast, copy=False)
            .transform(transforms.show_databases, copy=False)
            .transform(transforms.show_functions, copy=False)
            .transform(transforms.show_procedures, copy=False)
            .transform(transforms.show_parameters, copy=False)
            .transform(transforms.show_warehouses, copy=False)
            .transform(lambda e: transforms.show_schemas(e, self.database), copy=False)
            .transform(lambda e: transforms.show_tables_etc(e, self.database, self.schema), copy=False)
            .transform(lambda e: transforms.show_columns(e, self.database, self.schema), copy=False)
            .transform(lambda e: transforms.show_stages(e, self.database, self.schema), copy=False)
            .transform(lambda e: transforms.show_sequences(e, self.database, self.schema), copy=False)
            .transform(lambda e: transforms.show_indexes(e, self.database, self._duck_conn), copy=False)
            .transform(lambda e: transforms.show_keys(e, self._database, kind="PRIMARY"), copy=False)
            .transform(lambda e: transforms.show_keys(e, self._database, kind="UNIQUE"), copy=False)
            .transform(lambda e: transforms.show_keys(e, self._database, kind="FOREIGN"), copy=False)
            .transform(transforms.show_users, copy=False)
            .transform(transforms.create_user, copy=False)
            .transform(transforms.haversine, copy=False)
            .transform(transforms.hex_string, copy=False)
            .transform(transforms.sha256, copy=False)
            .transform(transforms.create_clone, copy=False)
            .transform(transforms.alias_in_join, copy=False)
            .transform(transforms.alter_table_strip_cluster_by, copy=False)
            .transform(transforms.numeric_agg_implicit_cast, copy=False)
            .transform(
                lambda e: transforms.create_stage(e, self.database, self.schema, self.storage),
                copy=False,
            )
            .transform(lambda e: transforms.create_file_format(e, self.database, self.schema), copy=False)
            .transform(
                lambda e: transforms.list_stage(e, self.database, self.schema, self.table_stages),
                copy=False,
            )
            .transform(
                lambda e: transforms.put_stage(e, self.database, self.schema, params, self.table_stages),
                copy=False,
            )
        )

    @staticmethod
    def _transform_explode(expression: Expr) -> list[Expr]:
        auto_seq_result = transforms.create_table_autoincrement(expression)
        if len(auto_seq_result) > 1:
            return auto_seq_result

        merge_result = transforms.merge(expression)
        if len(merge_result) > 1:
            return merge_result

        alter_result = transforms.alter_table_add_multiple_columns(expression)
        if len(alter_result) > 1:
            return alter_result

        overwrite_result = transforms.insert_overwrite(expression)
        if len(overwrite_result) > 1:
            return overwrite_result

        return [expression]

    def _execute_transformed(
        self,
        transformed: Expr,
        params: MutableParams | None = None,
        *,
        statement_type: StatementType = StatementType.UNKNOWN,
    ) -> QueryResult:
        cmd = expr.key_command(transformed)

        if (
            cmd == "CREATE"
            and isinstance(transformed, exp.Command)
            and re.search(r"\bMACRO\b", transformed.expression, re.IGNORECASE)
        ):
            raise snowflake.connector.errors.ProgrammingError(
                msg="SQL compilation error:\nsyntax error line 1 at position 0 unexpected 'AS'.",
                errno=1003,
                sqlstate="42000",
            )

        if sfqid := transformed.args.get("result_scan_sfqid"):
            if (source := self.results_cache.get(sfqid)) is None:
                raise snowflake.connector.errors.ProgrammingError(
                    msg=f"Statement {sfqid} not found", errno=709, sqlstate="02000"
                )
            if source.is_put:
                raise snowflake.connector.errors.ProgrammingError(
                    msg=f"Result for query {sfqid} has expired", errno=710, sqlstate="02000"
                )
            return self._cache(
                QueryResult(
                    sfqid=str(uuid.uuid4()),
                    statement_type=StatementType.SELECT,
                    columns=source.columns,
                    table=source.table,
                    rowcount=source.table.num_rows,
                    transformed=transformed,
                )
            )

        is_ddl = (
            (
                isinstance(transformed, (exp.Alter, exp.Comment, exp.Create, exp.Drop, exp.TruncateTable))
                and not transformed.args.get("merge_internal")
            )
            or bool(transformed.args.get("create_stage_name"))
            or bool(transformed.args.get("col_comments"))
        )
        if is_ddl and (self._in_transaction or not self._autocommit):
            self._duck_conn.commit()
            self._in_transaction = False

        bound = self.catalog.prepare(transformed, self._database, self._logical_schema)
        transformed = bound.expression.transform(lambda e: transforms.create_table_as(e, self._duck_conn), copy=False)
        cmd = expr.key_command(transformed)

        sql = transformed.sql(dialect="duckdb")

        if not sql:
            raise NotImplementedError(transformed.sql(dialect="snowflake"))

        if transformed.find(exp.Select) and (seed := transformed.args.get("seed")):
            sql = f"SELECT setseed({seed}); {sql}"

        result_sql: str | None = None
        synthetic_result: QueryResult | None = None

        if (
            not self._autocommit
            and isinstance(transformed, (exp.Insert, exp.Update, exp.Delete, exp.Merge, exp.Copy))
            and not transformed.args.get("create_stage_name")
            and not transformed.args.get("create_file_format_name")
            and not self._in_transaction
        ):
            self._duck_conn.begin()
            self._in_transaction = True

        affected_count = None
        result: pa.Table | None = None
        columns: tuple[Column, ...] | None = None
        try:
            if isinstance(transformed, exp.Copy):
                assert bound.target is not None
                synthetic_result = copy_into(
                    self._duck_conn,
                    self._database,
                    self._logical_schema,
                    transformed,
                    self.table_stages,
                    self.catalog,
                    bound.target,
                    self.storage,
                    params,
                )
            elif transformed.args.get("create_file_format_name"):
                logger.log_sql(sql, params)
                with self._duck_conn.cursor() as metadata_conn:
                    (affected_count,) = metadata_conn.execute(sql, params).fetchall()[0]
            else:
                logger.log_sql(sql, params)
                relation = self._duck_conn.sql(sql, params=params)
                if relation is not None:
                    result, columns = _materialize_relation(relation)
        except duckdb.BinderException as e:
            msg = expr.decode_ident(e.args[0])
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
                has_qualified_star = any(
                    isinstance(c.this, exp.Star) and c.table for c in transformed.find_all(exp.Column)
                )
                errno, sqlstate = (2001, "02000") if has_qualified_star else (904, "42000")
            elif "does not exist on left side of join" in msg or "does not exist on right side of join" in msg:
                errno, sqlstate = 2004, "42601"
            else:
                errno, sqlstate = 2043, "02000"
            raise snowflake.connector.errors.ProgrammingError(msg=msg, errno=errno, sqlstate=sqlstate) from e
        except duckdb.ResourceInUseException as e:
            raise snowflake.connector.errors.ProgrammingError(
                msg=expr.decode_ident(e.args[0]), errno=2002, sqlstate="42710"
            ) from e
        except duckdb.CatalogException as e:
            msg = expr.decode_ident(cast(str, e.args[0]).split("\n")[0])
            if transformed.args.get("set_schema") or transformed.args.get("set_database"):
                errno, sqlstate = 2043, "02000"
            else:
                errno, sqlstate = 2003, "42S02"
            raise snowflake.connector.errors.ProgrammingError(msg=msg, errno=errno, sqlstate=sqlstate) from e
        except duckdb.TransactionException as e:
            if "cannot rollback - no transaction is active" in str(
                e
            ) or "cannot commit - no transaction is active" in str(e):
                synthetic_result = QueryResult.status(statement_type=statement_type, transformed=transformed)
            else:
                raise e
        except duckdb.ConnectionException as e:
            raise snowflake.connector.errors.DatabaseError(msg=e.args[0], errno=250002, sqlstate="08003") from e
        except duckdb.ParserException as e:
            raise snowflake.connector.errors.ProgrammingError(msg=e.args[0], errno=1003, sqlstate="42000") from e
        except duckdb.ConversionException as e:
            msg = cast(str, e.args[0]).split("\n")[0]
            raise snowflake.connector.errors.ProgrammingError(msg=msg, errno=100035, sqlstate="22007") from e
        except duckdb.ConstraintException as e:
            msg = expr.decode_ident(cast(str, e.args[0]).split("\n")[0])
            if "NOT NULL constraint failed" in msg:
                raise snowflake.connector.errors.IntegrityError(msg=msg, errno=100072, sqlstate="22000") from e
            if "violates primary key constraint" in msg:
                errno = 200001
            elif "violates unique constraint" in msg:
                errno = 200006
            else:
                errno = 100000
            raise snowflake.connector.errors.ProgrammingError(msg=msg, errno=errno, sqlstate="22000") from e

        if isinstance(transformed, exp.Transaction):
            self._in_transaction = True
        elif isinstance(transformed, (exp.Commit, exp.Rollback)):
            self._in_transaction = False

        bound.commit(in_transaction=self._in_transaction)

        if set_database := transformed.args.get("set_database"):
            self._database = set_database
            self.database_set = True
            if not transformed.args.get("set_schema"):
                self._reset_schema()
            synthetic_result = QueryResult.status(statement_type=statement_type, transformed=transformed)

        if set_schema := transformed.args.get("set_schema"):
            self._schema = set_schema
            self.schema_set = True
            synthetic_result = QueryResult.status(statement_type=statement_type, transformed=transformed)

        elif (set_autocommit := transformed.args.get("set_autocommit")) is not None:
            self.set_autocommit(set_autocommit)

        elif create_db_name := transformed.args.get("create_db_name"):
            self._init_database(create_db_name)
            synthetic_result = QueryResult.status(
                f"Database {expr.decode_ident(create_db_name)} successfully created.",
                statement_type=statement_type,
                transformed=transformed,
            )

        elif stage_name := transformed.args.get("create_stage_name"):
            affected_count = _affected_count(result)
            if affected_count > 0:
                synthetic_result = QueryResult.status(
                    f"Stage area {stage_name} successfully created.",
                    statement_type=statement_type,
                    transformed=transformed,
                )
            elif transformed.args.get("create_stage_if_not_exists"):
                synthetic_result = QueryResult.status(
                    f"{stage_name} already exists, statement succeeded.",
                    statement_type=statement_type,
                    transformed=transformed,
                )
            else:
                raise snowflake.connector.errors.ProgrammingError(
                    msg=f"SQL compilation error:\nObject '{stage_name}' already exists.",
                    errno=2002,
                    sqlstate="42710",
                )

        elif format_name := transformed.args.get("create_file_format_name"):
            assert affected_count is not None
            if affected_count > 0:
                synthetic_result = QueryResult.status(
                    f"File format {format_name} successfully created.",
                    statement_type=statement_type,
                    transformed=transformed,
                )
            elif transformed.args.get("create_file_format_if_not_exists"):
                synthetic_result = QueryResult.status(
                    f"{format_name} already exists, statement succeeded.",
                    statement_type=statement_type,
                    transformed=transformed,
                )
            else:
                raise snowflake.connector.errors.ProgrammingError(
                    msg=f"SQL compilation error:\nObject '{format_name}' already exists.",
                    errno=2002,
                    sqlstate="42710",
                )

        elif transformed.args.get("list_stage_name") or transformed.args.get("put_stage_data"):
            result_sql = stage.complete_stage_lookup(transformed, _first_row(result), self.storage)

        elif cmd == "INSERT":
            affected_count = _affected_count(result)
            synthetic_result = QueryResult.dml_counts(
                [("number of rows inserted", affected_count)],
                statement_type=statement_type,
                transformed=transformed,
            )

        elif cmd == "UPDATE":
            affected_count = _affected_count(result)
            synthetic_result = QueryResult.dml_counts(
                [("number of rows updated", affected_count), ("number of multi-joined rows updated", 0)],
                statement_type=statement_type,
                rowcount=affected_count,
                transformed=transformed,
            )

        elif cmd == "DELETE":
            affected_count = _affected_count(result)
            synthetic_result = QueryResult.dml_counts(
                [("number of rows deleted", affected_count)],
                statement_type=statement_type,
                transformed=transformed,
            )

        elif cmd in {"TRUNCATETABLE", "COMMIT", "ROLLBACK", "TRANSACTION"}:
            synthetic_result = QueryResult.status(statement_type=statement_type, transformed=transformed)

        elif cmd in {"DESCRIBE TABLE", "DESCRIBE VIEW"}:
            result_sql = self.catalog.describe_sql(bound, self._database, self._logical_schema)

        elif eid := transformed.find(exp.Identifier, bfs=False):
            raw_ident = bound.target.table if bound.target is not None else eid.name
            ident = expr.decode_ident(raw_ident)
            if cmd == "CREATE SCHEMA" and ident:
                table = transformed.find(exp.Table)
                assert table and table.db
                database = table.catalog or self._database
                assert database
                schema = table.db
                self._duck_conn.execute(f"SET schema='{database}.{schema}'")
                self._database = database
                self.database_set = True
                self._schema = schema
                self.schema_set = True
                synthetic_result = QueryResult.status(
                    f"Schema {ident} successfully created.", statement_type=statement_type, transformed=transformed
                )

            elif cmd == "CREATE SEQUENCE" and ident:
                synthetic_result = QueryResult.status(
                    f"Sequence {ident} successfully created.", statement_type=statement_type, transformed=transformed
                )

            elif cmd == "CREATE TABLE" and ident:
                synthetic_result = QueryResult.status(
                    f"Table {ident} successfully created.", statement_type=statement_type, transformed=transformed
                )

            elif cmd.startswith("ALTER") and ident:
                synthetic_result = QueryResult.status(statement_type=statement_type, transformed=transformed)

            elif cmd == "CREATE VIEW" and ident:
                synthetic_result = QueryResult.status(
                    f"View {ident} successfully created.", statement_type=statement_type, transformed=transformed
                )

            elif cmd.startswith("DROP") and ident:
                synthetic_result = QueryResult.status(
                    f"{ident} successfully dropped.", statement_type=statement_type, transformed=transformed
                )

                if cmd == "DROP DATABASE" and raw_ident == self._database:
                    self._database = None
                    self._schema = None
                    self.database_set = False
                    self.schema_set = False

                elif cmd == "DROP SCHEMA" and self.schema_set:
                    table = transformed.find(exp.Table)
                    assert table and table.db
                    if (table.catalog or self._database) == self._database and table.db == self._logical_schema:
                        self._reset_schema()
        elif (
            cmd == "CREATE"
            and isinstance(transformed, exp.Command)
            and isinstance(transformed.expression, str)
            and transformed.expression.upper().startswith(" SECRET")
        ):
            match = re.search(r"SECRET\s+(\w+)\s*\(", transformed.expression, re.IGNORECASE)
            secret_name = match[1].upper() if match else "UNKNOWN"
            synthetic_result = QueryResult.status(
                f"Secret {secret_name} successfully created.", statement_type=statement_type, transformed=transformed
            )

        if synthetic_result is not None:
            return self._cache(synthetic_result)

        if result_sql:
            logger.log_sql(result_sql)
            relation = self._duck_conn.sql(result_sql)
            assert relation is not None
            result, columns = _materialize_relation(relation)

        assert result is not None and columns is not None
        if transformed.args.get("merge_counts"):
            affected_count = int(sum(cast(pa.Scalar, c[0]).as_py() for c in result.columns))
        rowcount = affected_count if affected_count is not None else result.num_rows
        return self._cache(
            QueryResult(
                sfqid=str(uuid.uuid4()),
                statement_type=statement_type,
                columns=columns,
                table=result,
                rowcount=rowcount,
                transformed=transformed,
                is_put=bool(transformed.args.get("put_stage_data")),
            )
        )


def _materialize_relation(relation: DuckDBPyRelation) -> tuple[pa.Table, tuple[Column, ...]]:
    decoded_names = [expr.decode_ident(col) for col in relation.columns]
    columns = tuple(
        Column(name, SnowflakeType.from_duckdb(str(type_)))
        for name, type_ in zip(decoded_names, relation.types, strict=True)
    )
    table = relation.to_arrow_table()
    if decoded_names != table.column_names:
        table = table.rename_columns(decoded_names)
    return table, columns


def _affected_count(table: pa.Table | None) -> int:
    assert table is not None
    return cast(pa.Scalar, table.column(0)[0]).as_py()


def _first_row(table: pa.Table | None) -> tuple | None:
    if table is None or table.num_rows == 0:
        return None
    return tuple(cast(pa.Scalar, column[0]).as_py() for column in table.columns)
