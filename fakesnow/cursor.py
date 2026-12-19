# ruff: noqa: SLF001
from __future__ import annotations

import importlib
import os
import re
import sys
import uuid
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from string import Template
from types import TracebackType
from typing import TYPE_CHECKING, Any, Self, cast

import duckdb
import pyarrow  # needed by to_arrow_table()
import snowflake.connector.errors
from duckdb import DuckDBPyConnection, DuckDBPyRelation
from snowflake.connector.cursor import ResultMetadata
from snowflake.connector.result_batch import ResultBatch
from sqlglot import Expr, exp
from sqlglot.errors import ParseError

import fakesnow.checks as checks
import fakesnow.expr as expr
import fakesnow.transforms as transforms
from fakesnow import logger
from fakesnow.copy_into import copy_into
from fakesnow.dialect import parse_one, syntax_error
from fakesnow.params import MutableParams
from fakesnow.rowtype import ColumnInfo, columns_as_rowtype, describe_as_result_metadata, rowtype_as_result_metadata
from fakesnow.transforms import stage
from fakesnow.transforms.merge import operations as merge_operations

if TYPE_CHECKING:
    # don't require pandas at import time
    import pandas as pd
    from snowflake.connector import SnowflakeConnection

    # avoid circular import
    from fakesnow.conn import FakeSnowflakeConnection


try:  # Connector 5.x
    _Converter = importlib.import_module("snowflake.connector._internal.binding_converters").ClientSideBindingConverter
except ModuleNotFoundError as e:  # Connector 4.x
    if e.name not in {"snowflake.connector._internal", "snowflake.connector._internal.binding_converters"}:
        raise
    _Converter = importlib.import_module("snowflake.connector.converter").SnowflakeConverter  # ty: ignore[missing-attribute]


SCHEMA_UNSET = "schema_unset"
SQL_SUCCESS = "SELECT 'Statement executed successfully.' as 'status'"
SQL_INSERTED_ROWS = Template("SELECT ${count} as 'number of rows inserted'")
SQL_UPDATED_ROWS = Template("SELECT ${count} as 'number of rows updated', 0 as 'number of multi-joined rows updated'")
SQL_DELETED_ROWS = Template("SELECT ${count} as 'number of rows deleted'")
SQL_COPY_ROWS = Template(
    "SELECT '${file}' as file, 'LOADED' as status, ${count} as rows_parsed, "
    "${count} as rows_loaded, 1 as error_limit, 0 as errors_seen, "
    "NULL as first_error, NULL as first_error_line, NULL as first_error_character, "
    "NULL as first_error_column_name"
)


def _status_sql(message: str) -> str:
    return f"SELECT {exp.Literal.string(message).sql(dialect='duckdb')} AS status"


# The result columns snowflake reports when asked to describe a statement without running it.
# The counts are placeholders, only the column names and types are used.
DESCRIBE_RESULT_SQL: dict[type[Expr], str] = {
    exp.Create: SQL_SUCCESS,
    exp.Drop: SQL_SUCCESS,
    exp.Alter: SQL_SUCCESS,
    exp.TruncateTable: SQL_SUCCESS,
    exp.Insert: SQL_INSERTED_ROWS.substitute(count=0),
    exp.Update: SQL_UPDATED_ROWS.substitute(count=0),
    exp.Delete: SQL_DELETED_ROWS.substitute(count=0),
}


@dataclass
class QueryResultMetadata:
    type_id: int
    batch_rowcount: int | None = None


@dataclass
class CachedQueryResult:
    table: pyarrow.Table
    rowcount: int
    columns: tuple[tuple[str, str], ...]
    transformed: Expr
    # Statement metadata is only populated for queries submitted to the HTTP server.
    metadata: QueryResultMetadata | None = None

    def rowtype(self) -> list[ColumnInfo]:
        return columns_as_rowtype(self.columns)


class FakeSnowflakeCursor:
    def __init__(
        self,
        conn: FakeSnowflakeConnection,
        duck_conn: DuckDBPyConnection,
        use_dict_result: bool = False,
    ) -> None:
        """Create a fake snowflake cursor backed by DuckDB.

        Args:
            conn (FakeSnowflakeConnection): Used to maintain current database and schema.
            duck_conn (DuckDBPyConnection): DuckDB connection.
            use_dict_result (bool, optional): If true rows are returned as dicts otherwise they
                are returned as tuples. Defaults to False.
        """
        self._conn = conn
        self._duck_conn = duck_conn
        self._use_dict_result = use_dict_result
        self._current_result: CachedQueryResult | None = None
        self._last_transformed = None
        self._sqlstate = None
        self._arraysize = 1
        self._arrow_table = None
        self._arrow_table_fetch_index = None
        self._rowcount = None
        self._sfqid = None
        self._converter = _Converter()
        self._prefetch_hook: Callable[[], None] | None = None

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        pass

    @property
    def arraysize(self) -> int:
        return self._arraysize

    @arraysize.setter
    def arraysize(self, value: int) -> None:
        self._arraysize = value

    def close(self) -> bool:
        self._current_result = None
        self._last_transformed = None
        return True

    def describe(self, command: str, *args: Any, **kwargs: Any) -> list[ResultMetadata]:
        """Return the schema of the result without executing the query.

        Takes the same arguments as execute

        Returns:
            list[ResultMetadata]: _description_
        """

        describe = f"DESCRIBE {command}"
        self.execute(describe, *args, **kwargs)
        return describe_as_result_metadata(self.fetchall())

    @property
    def description(self) -> list[ResultMetadata] | None:
        if self._current_result is None:
            return None
        return rowtype_as_result_metadata(self._current_result.rowtype())

    def _describe_only(self, command: str) -> list | None:
        """Describe the result columns of command without executing it.

        Snowflake does this for describeOnly requests, which clients send before executing a
        prepared statement, eg: the JDBC driver before a batch insert.

        Returns None for statements we can only describe by running them.
        """

        expression = parse_one(command)

        if result_sql := DESCRIBE_RESULT_SQL.get(type(expression)):
            describe = result_sql
        elif isinstance(expression, exp.Merge):
            # a merge reports a count per operation it performs, so the columns depend on its
            # WHEN clauses. the counts are placeholders, only the names and types are used.
            counts = ", ".join(
                f"0 as 'number of rows {op}'" for op, indices in merge_operations(expression).items() if indices
            )
            describe = f"SELECT {counts}"
        elif isinstance(expression, exp.Select):
            # a describe request carries no bindings, so replace the placeholders with null to
            # make the statement runnable. it doesn't change the columns the query returns.
            describe = expression.transform(lambda e: exp.Null() if isinstance(e, exp.Placeholder) else e).sql(
                dialect="snowflake"
            )
        else:
            return None

        self.execute(f"DESCRIBE {describe}")
        return self.fetchall()

    def execute(
        self,
        command: str,
        params: Sequence[Any] | dict[Any, Any] | None = None,
        *args: Any,
        **kwargs: Any,
    ) -> FakeSnowflakeCursor:
        try:
            self._sqlstate = None
            self._prefetch_hook = None

            if os.environ.get("FAKESNOW_DEBUG") == "snowflake":
                p = params or kwargs.get("binding_params")
                print(f"{command};params={p}" if p else f"{command};", file=sys.stderr)

            command = self._inline_variables(command)
            if kwargs.get("binding_params"):
                # params have come via the server
                params = kwargs["binding_params"]
            else:
                command, params = self._rewrite_with_params(command, params)

            # convert tuple to mutable list
            if not isinstance(params, (list, dict)) and params is not None:
                params = list(params)

            if self._conn.nop_regexes and any(re.match(p, command, re.IGNORECASE) for p in self._conn.nop_regexes):
                transformed = transforms.SUCCESS_NOP
                self._execute(transformed, params)
                return self

            expression = parse_one(command)
            self.check_db_and_schema(expression)

            for statement in self._transform_explode(expression):
                transformed = self._transform(statement, params)
                # a statement split into several, eg: MERGE, keeps the placeholders in whichever
                # part reads the source rows. duckdb rejects params for the parts without any.
                self._execute(transformed, params if transformed.find(exp.Placeholder) else None)

            if not kwargs.get("server") and (put_stage_data := transformed.args.get("put_stage_data")):
                self._put_file(put_stage_data)

            return self
        except snowflake.connector.errors.ProgrammingError as e:
            self._sqlstate = e.sqlstate
            raise e
        except duckdb.InvalidInputException as e:
            message = str(e)
            if "Values were not provided for the following parameters:" not in message:
                raise
            error = snowflake.connector.errors.ProgrammingError(msg=message, errno=2049, sqlstate="42601")
            self._sqlstate = error.sqlstate
            raise error from None
        except ParseError as e:
            error = syntax_error(e)
            self._sqlstate = error.sqlstate
            raise error from None
        except NotImplementedError as e:
            msg = f"{e} not implemented. Please raise an issue via https://github.com/tekumara/fakesnow/issues/new"
            raise snowflake.connector.errors.ProgrammingError(msg=msg, errno=9999, sqlstate="99999") from e

    def execute_async(
        self,
        command: str,
        params: Sequence[Any] | dict[Any, Any] | None = None,
        *args: Any,
        **kwargs: Any,
    ) -> FakeSnowflakeCursor:
        return self.execute(command, params, *args, **kwargs)

    def get_results_from_sfqid(self, sfqid: str) -> None:
        def prefetch() -> None:
            if not self._restore_result(sfqid):
                raise snowflake.connector.errors.DatabaseError(
                    "Cannot retrieve data on the status of this query. "
                    "No information returned from server for query '{}'"
                )
            self._prefetch_hook = None

        self._prefetch_hook = prefetch

    def _restore_result(self, sfqid: str) -> bool:
        if (result := self._conn.results_cache.get(sfqid)) is None:
            return False
        if result.transformed.args.get("put_stage_data"):
            raise snowflake.connector.errors.ProgrammingError(msg="Result not found", errno=612, sqlstate="02000")
        self._use_result(sfqid, result)
        return True

    def _use_result(self, sfqid: str, result: CachedQueryResult) -> None:
        self._current_result = result
        self._arrow_table = result.table
        self._rowcount = result.rowcount
        self._last_transformed = result.transformed
        self._sfqid = sfqid
        self._arrow_table_fetch_index = None

    def _store_result(self, result: CachedQueryResult, sfqid: str | None = None) -> None:
        sfqid = sfqid or str(uuid.uuid4())
        self._conn.results_cache[sfqid] = result
        self._use_result(sfqid, result)

    def _put_file(self, put_stage_data: stage.PutStage) -> None:
        _df = pyarrow.Table.from_pylist([stage.upload_file(put_stage_data)])
        relation = self._duck_conn.sql("select * from _df")
        assert relation is not None
        table, columns = _materialize_relation(relation)
        assert self._sfqid and self._last_transformed is not None
        self._store_result(CachedQueryResult(table, table.num_rows, columns, self._last_transformed), self._sfqid)

    def check_db_and_schema(self, expression: Expr) -> None:
        no_database, no_schema = checks.is_unqualified_table_expression(expression)

        if no_database and not self._conn.database_set:
            cmd = expr.key_command(expression)
            raise snowflake.connector.errors.ProgrammingError(
                msg=f"Cannot perform {cmd}. This session does not have a current database. Call 'USE DATABASE', or use a qualified name.",  # noqa: E501
                errno=90105,
                sqlstate="22000",
            )
        elif no_schema and not self._conn.schema_set:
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
            .transform(transforms.update_variables, variables=self._conn.variables, copy=False)
            .transform(transforms.current_version, copy=False)
            .transform(transforms.current_database_schema, copy=False)
            .transform(transforms.set_schema, current_database=self._conn._database, copy=False)
            .transform(transforms.create_database, db_path=self._conn.db_path, copy=False)
            .transform(transforms.extract_comment_on_columns, copy=False)
            .transform(transforms.information_schema_fs, copy=False)
            .transform(transforms.information_schema_databases, current_schema=self._conn.schema, copy=False)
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
            .transform(lambda e: transforms.show_schemas(e, self._conn.database), copy=False)
            .transform(lambda e: transforms.show_tables_etc(e, self._conn.database, self._conn.schema), copy=False)
            .transform(lambda e: transforms.show_columns(e, self._conn.database, self._conn.schema), copy=False)
            .transform(lambda e: transforms.show_stages(e, self._conn.database, self._conn.schema), copy=False)
            .transform(lambda e: transforms.show_sequences(e, self._conn.database, self._conn.schema), copy=False)
            .transform(lambda e: transforms.show_indexes(e, self._conn.database, self._duck_conn), copy=False)
            # TODO collapse into a single show_keys function
            .transform(lambda e: transforms.show_keys(e, self._conn._database, kind="PRIMARY"), copy=False)
            .transform(lambda e: transforms.show_keys(e, self._conn._database, kind="UNIQUE"), copy=False)
            .transform(lambda e: transforms.show_keys(e, self._conn._database, kind="FOREIGN"), copy=False)
            .transform(transforms.show_users, copy=False)
            .transform(transforms.create_user, copy=False)
            .transform(transforms.haversine, copy=False)
            .transform(transforms.hex_string, copy=False)
            .transform(transforms.sha256, copy=False)
            .transform(transforms.create_clone, copy=False)
            .transform(transforms.alias_in_join, copy=False)
            .transform(transforms.alias_in_where, copy=False)
            .transform(transforms.alter_table_strip_cluster_by, copy=False)
            .transform(transforms.numeric_agg_implicit_cast, copy=False)
            .transform(lambda e: transforms.create_stage(e, self._conn.database, self._conn.schema), copy=False)
            .transform(lambda e: transforms.create_file_format(e, self._conn.database, self._conn.schema), copy=False)
            .transform(
                lambda e: transforms.list_stage(e, self._conn.database, self._conn.schema, self._conn.table_stages),
                copy=False,
            )
            .transform(
                lambda e: transforms.put_stage(
                    e, self._conn.database, self._conn.schema, params, self._conn.table_stages
                ),
                copy=False,
            )
        )

    def _transform_explode(self, expression: Expr) -> list[Expr]:
        # Applies transformations that require splitting the expression into multiple expressions
        # Split transforms have limited support at the moment.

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

        # Return original expression if no transform applied
        return [expression]

    def _execute(self, transformed: Expr, params: MutableParams | None = None) -> None:
        self._current_result = None
        self._arrow_table = None
        self._arrow_table_fetch_index = None
        self._rowcount = None
        self._sfqid = None

        cmd = expr.key_command(transformed)

        if (
            cmd == "CREATE"
            and isinstance(transformed, exp.Command)
            and re.search(r"\bMACRO\b", transformed.expression, re.IGNORECASE)
        ):
            # Snowflake has no CREATE MACRO statement, so it fails as a syntax error rather than
            # silently creating a DuckDB macro as a side effect.
            raise snowflake.connector.errors.ProgrammingError(
                msg="SQL compilation error:\nsyntax error line 1 at position 0 unexpected 'AS'.",
                errno=1003,
                sqlstate="42000",
            )

        if sfqid := transformed.args.get("result_scan_sfqid"):
            if (source := self._conn.results_cache.get(sfqid)) is None:
                raise snowflake.connector.errors.ProgrammingError(
                    msg=f"Statement {sfqid} not found", errno=709, sqlstate="02000"
                )
            if source.transformed.args.get("put_stage_data"):
                # PUT's result is produced by the client, not stored as a SQL result.
                raise snowflake.connector.errors.ProgrammingError(
                    msg=f"Result for query {sfqid} has expired", errno=710, sqlstate="02000"
                )
            # RESULT_SCAN is a new SELECT, not a restoration of the original statement.
            self._store_result(CachedQueryResult(source.table, source.table.num_rows, source.columns, transformed))
            return

        # Snowflake implicitly commits any active transaction before executing DDL statements,
        # whether the transaction started implicitly (autocommit=False) or via explicit BEGIN.
        # Commit before temporary-table preparation so catalog lookups do not run inside an
        # aborted transaction and temp catalog DDL is never rolled back.
        # see https://docs.snowflake.com/en/sql-reference/transactions#ddl
        # and https://docs.snowflake.com/en/sql-reference/sql-ddl-summary
        is_ddl = (
            (
                isinstance(transformed, (exp.Alter, exp.Comment, exp.Create, exp.Drop, exp.TruncateTable))
                and not transformed.args.get("merge_internal")
            )
            or bool(transformed.args.get("create_stage_name"))
            or bool(transformed.args.get("col_comments"))
        )
        if is_ddl and (self._conn._in_transaction or not self._conn._autocommit):
            self._duck_conn.commit()
            self._conn._in_transaction = False

        bound = self._conn.catalog.prepare(transformed, self._conn._database, self._conn._logical_schema)
        transformed = bound.expression.transform(lambda e: transforms.create_table_as(e, self._duck_conn), copy=False)
        cmd = expr.key_command(transformed)

        sql = transformed.sql(dialect="duckdb")

        if not sql:
            raise NotImplementedError(transformed.sql(dialect="snowflake"))

        if transformed.find(exp.Select) and (seed := transformed.args.get("seed")):
            sql = f"SELECT setseed({seed}); {sql}"

        result_sql = None

        if (
            not self._conn._autocommit
            # Start implicit transaction for DML (INSERT, UPDATE, DELETE, MERGE, COPY)
            # see https://docs.snowflake.com/en/sql-reference/transactions#autocommit
            # don't treat CREATE STAGE or CREATE FILE FORMAT as DML statements (they're transformed to INSERTs)
            and isinstance(transformed, (exp.Insert, exp.Update, exp.Delete, exp.Merge, exp.Copy))
            and not transformed.args.get("create_stage_name")
            and not transformed.args.get("create_file_format_name")
            and not self._conn._in_transaction
        ):
            self._duck_conn.begin()
            self._conn._in_transaction = True

        affected_count = None
        result: pyarrow.Table | None = None
        columns: tuple[tuple[str, str], ...] | None = None
        try:
            if isinstance(transformed, exp.Copy):
                assert bound.target is not None
                sql = copy_into(
                    self._duck_conn,
                    self._conn._database,
                    self._conn._logical_schema,
                    transformed,
                    self._conn.table_stages,
                    self._conn.catalog,
                    bound.target,
                    params,
                )
                relation = self._duck_conn.sql(sql)
                assert relation is not None
                result, columns = _materialize_relation(relation)
            elif transformed.args.get("create_file_format_name"):
                # File formats persist without committing the caller's DML. A separate DuckDB
                # cursor uses an independent transaction, avoiding cross-database writes too.
                logger.log_sql(sql, params)
                with self._duck_conn.cursor() as metadata_conn:
                    (affected_count,) = metadata_conn.execute(sql, params).fetchall()[0]
            else:
                logger.log_sql(sql, params)
                # a relation returns arrow without the extra copy made by the DB-API result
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
            # DuckDB reports a duplicate CREATE DATABASE as an attach conflict.
            raise snowflake.connector.errors.ProgrammingError(
                msg=expr.decode_ident(e.args[0]), errno=2002, sqlstate="42710"
            ) from e
        except duckdb.CatalogException as e:
            # minimal processing to make it look like a snowflake exception, message content may differ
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
                # snowflake doesn't error on rollback or commit outside a tx
                result_sql = SQL_SUCCESS
            else:
                raise e
        except duckdb.ConnectionException as e:
            raise snowflake.connector.errors.DatabaseError(msg=e.args[0], errno=250002, sqlstate="08003") from e
        except duckdb.ParserException as e:
            raise snowflake.connector.errors.ProgrammingError(msg=e.args[0], errno=1003, sqlstate="42000") from e
        except duckdb.ConversionException as e:
            # a value that can't be cast, eg: a time zone name snowflake wouldn't accept either.
            # snowflake reports this as an error rather than failing, message content may differ.
            msg = cast(str, e.args[0]).split("\n")[0]
            raise snowflake.connector.errors.ProgrammingError(msg=msg, errno=100035, sqlstate="22007") from e
        except duckdb.ConstraintException as e:
            # message content may differ from Snowflake
            msg = expr.decode_ident(cast(str, e.args[0]).split("\n")[0])
            if "NOT NULL constraint failed" in msg:
                # the connector raises IntegrityError for this vendor code, see VENDOR_CODE_TO_EXCEPTION
                raise snowflake.connector.errors.IntegrityError(msg=msg, errno=100072, sqlstate="22000") from e
            if "violates primary key constraint" in msg:
                errno = 200001
            elif "violates unique constraint" in msg:
                errno = 200006
            else:
                errno = 100000
            raise snowflake.connector.errors.ProgrammingError(msg=msg, errno=errno, sqlstate="22000") from e

        if isinstance(transformed, exp.Transaction):
            self._conn._in_transaction = True
        elif isinstance(transformed, (exp.Commit, exp.Rollback)):
            self._conn._in_transaction = False

        bound.commit(in_transaction=self._conn._in_transaction)

        if set_database := transformed.args.get("set_database"):
            self._conn._database = set_database
            self._conn.database_set = True
            if not transformed.args.get("set_schema"):
                self._conn._reset_schema()
            result_sql = SQL_SUCCESS

        if set_schema := transformed.args.get("set_schema"):
            self._conn._schema = set_schema
            self._conn.schema_set = True
            result_sql = SQL_SUCCESS

        elif (set_autocommit := transformed.args.get("set_autocommit")) is not None:
            self._conn.autocommit(set_autocommit)

        elif create_db_name := transformed.args.get("create_db_name"):
            self._conn._init_database(create_db_name)
            result_sql = _status_sql(f"Database {expr.decode_ident(create_db_name)} successfully created.")

        elif stage_name := transformed.args.get("create_stage_name"):
            affected_count = _affected_count(result)
            if affected_count > 0:
                result_sql = _status_sql(f"Stage area {stage_name} successfully created.")
            elif transformed.args.get("create_stage_if_not_exists"):
                result_sql = _status_sql(f"{stage_name} already exists, statement succeeded.")
            else:
                raise snowflake.connector.errors.ProgrammingError(
                    msg=f"SQL compilation error:\nObject '{stage_name}' already exists.",
                    errno=2002,
                    sqlstate="42710",
                )

        elif format_name := transformed.args.get("create_file_format_name"):
            assert affected_count is not None
            if affected_count > 0:
                result_sql = _status_sql(f"File format {format_name} successfully created.")
            elif transformed.args.get("create_file_format_if_not_exists"):
                result_sql = _status_sql(f"{format_name} already exists, statement succeeded.")
            else:
                raise snowflake.connector.errors.ProgrammingError(
                    msg=f"SQL compilation error:\nObject '{format_name}' already exists.",
                    errno=2002,
                    sqlstate="42710",
                )

        elif transformed.args.get("list_stage_name") or transformed.args.get("put_stage_data"):
            result_sql = stage.complete_stage_lookup(transformed, _first_row(result))

        elif cmd == "INSERT":
            affected_count = _affected_count(result)
            result_sql = SQL_INSERTED_ROWS.substitute(count=affected_count)

        elif cmd == "UPDATE":
            affected_count = _affected_count(result)
            result_sql = SQL_UPDATED_ROWS.substitute(count=affected_count)

        elif cmd == "DELETE":
            affected_count = _affected_count(result)
            result_sql = SQL_DELETED_ROWS.substitute(count=affected_count)

        elif cmd in {"TRUNCATETABLE", "COMMIT", "ROLLBACK", "TRANSACTION"}:
            result_sql = SQL_SUCCESS

        elif cmd in {"DESCRIBE TABLE", "DESCRIBE VIEW"}:
            # DESCRIBE TABLE/VIEW has already been run above to detect and error if the table exists
            # We now rerun DESCRIBE TABLE/VIEW but transformed with columns to match Snowflake
            result_sql = self._conn.catalog.describe_sql(bound, self._conn._database, self._conn._logical_schema)

        elif eid := transformed.find(exp.Identifier, bfs=False):
            raw_ident = bound.target.table if bound.target is not None else eid.name
            ident = expr.decode_ident(raw_ident)
            if cmd == "CREATE SCHEMA" and ident:
                table = transformed.find(exp.Table)
                assert table and table.db
                database = table.catalog or self._conn._database
                assert database
                schema = table.db
                self._duck_conn.execute(f"SET schema='{database}.{schema}'")
                self._conn._database = database
                self._conn.database_set = True
                self._conn._schema = schema
                self._conn.schema_set = True
                result_sql = _status_sql(f"Schema {ident} successfully created.")

            elif cmd == "CREATE SEQUENCE" and ident:
                result_sql = _status_sql(f"Sequence {ident} successfully created.")

            elif cmd == "CREATE TABLE" and ident:
                result_sql = _status_sql(f"Table {ident} successfully created.")

            elif cmd.startswith("ALTER") and ident:
                result_sql = SQL_SUCCESS

            elif cmd == "CREATE VIEW" and ident:
                result_sql = _status_sql(f"View {ident} successfully created.")

            elif cmd.startswith("DROP") and ident:
                result_sql = _status_sql(f"{ident} successfully dropped.")

                # if dropping the current database/schema then reset conn metadata
                if cmd == "DROP DATABASE" and raw_ident == self._conn._database:
                    self._conn._database = None
                    self._conn._schema = None
                    self._conn.database_set = False
                    self._conn.schema_set = False

                elif cmd == "DROP SCHEMA" and self._conn.schema_set:
                    table = transformed.find(exp.Table)
                    assert table and table.db
                    if (
                        table.catalog or self._conn._database
                    ) == self._conn._database and table.db == self._conn._logical_schema:
                        self._conn._reset_schema()
        elif (
            cmd == "CREATE"
            and isinstance(transformed, exp.Command)
            and isinstance(transformed.expression, str)
            and transformed.expression.upper().startswith(" SECRET")
        ):
            match = re.search(r"SECRET\s+(\w+)\s*\(", transformed.expression, re.IGNORECASE)
            secret_name = match[1].upper() if match else "UNKNOWN"
            result_sql = _status_sql(f"Secret {secret_name} successfully created.")

        if result_sql:
            logger.log_sql(result_sql)
            relation = self._duck_conn.sql(result_sql)
            assert relation is not None
            result, columns = _materialize_relation(relation)

        assert result is not None and columns is not None
        if transformed.args.get("merge_counts"):
            # a merge returns a count per operation, but snowflake reports their total as the
            # rows affected, not the single row those counts are in
            affected_count = int(sum(cast(pyarrow.Scalar, c[0]).as_py() for c in result.columns))
        rowcount = affected_count if affected_count is not None else result.num_rows
        self._store_result(CachedQueryResult(result, rowcount, columns, transformed))

    def _try_batch_insert(self, command: str, seqparams: Sequence[Any], *, server: bool) -> bool:
        """Fast-path simple parameterized INSERT ... VALUES (?, ...) batches via Arrow."""
        if not isinstance(seqparams, Sequence) or len(seqparams) <= 1 or self._conn.nop_regexes:
            return False
        if not server and self._conn._paramstyle != "qmark":
            return False

        first = seqparams[0]
        if not isinstance(first, Sequence) or isinstance(first, (str, bytes, bytearray)):
            return False
        num_cols = len(first)
        if num_cols == 0 or any(
            not isinstance(row, Sequence) or isinstance(row, (str, bytes, bytearray)) or len(row) != num_cols
            for row in seqparams[1:]
        ):
            return False

        inlined = self._inline_variables(command)
        try:
            expression = parse_one(inlined)
        except ParseError:
            return False

        if (
            not isinstance(expression, exp.Insert)
            or expression.args.get("overwrite")
            or not isinstance(expression.expression, exp.Values)
            or len(expression.expression.expressions) != 1
        ):
            return False

        row_tuple = expression.expression.expressions[0]
        if not isinstance(row_tuple, exp.Tuple) or len(row_tuple.expressions) != num_cols:
            return False
        if not all(isinstance(e, exp.Placeholder) and e.this is None for e in row_tuple.expressions):
            return False

        columns: list[pyarrow.Array] = []
        for col_idx in range(num_cols):
            col_values = [row[col_idx] for row in seqparams]
            if any(isinstance(v, (tuple, list, dict)) for v in col_values):
                return False
            try:
                columns.append(pyarrow.array(col_values))
            except (pyarrow.ArrowException, OverflowError, TypeError, ValueError):
                return False

        batch_name = f"_fs_batch_{uuid.uuid4().hex}"
        batch_table = pyarrow.Table.from_arrays(columns, names=[f"_c{i}" for i in range(num_cols)])
        expression.set("expression", exp.select(exp.Star()).from_(batch_name))

        self._sqlstate = None
        self._prefetch_hook = None
        try:
            self.check_db_and_schema(expression)
            transformed = self._transform(expression, None)
            self._duck_conn.register(batch_name, batch_table)
            try:
                self._execute(transformed)
            finally:
                self._duck_conn.unregister(batch_name)
        except snowflake.connector.errors.ProgrammingError as e:
            self._sqlstate = e.sqlstate
            raise
        return True

    def executemany(
        self,
        command: str,
        seqparams: Sequence[Any] | dict[str, Any],
        **kwargs: Any,
    ) -> FakeSnowflakeCursor:
        if isinstance(seqparams, dict):
            # see https://docs.snowflake.com/en/developer-guide/python-connector/python-connector-api
            raise NotImplementedError("executemany dict params")

        if self._try_batch_insert(command, seqparams, server=bool(kwargs.get("server"))):
            return self

        # Snowflake combines INSERT bindings into one statement. Other embedded DML runs
        # separately: rowcount is the total, but the query ID belongs to the last execution.
        batch_counts: list[int] | None = None
        affected_count: int | None = None
        for p in seqparams:
            if kwargs.get("server"):
                self.execute(command, binding_params=p, **kwargs)
            else:
                self.execute(command, p, **kwargs)

            transformed = self._last_transformed
            if (
                transformed
                and (
                    isinstance(transformed, (exp.Insert, exp.Update, exp.Delete, exp.Merge, exp.MultitableInserts))
                    or transformed.args.get("merge_counts")
                )
                and not transformed.args.get("create_stage_name")
                and not transformed.args.get("create_file_format_name")
            ):
                assert self._current_result is not None
                affected_count = (affected_count or 0) + self._current_result.rowcount
                if kwargs.get("server") or isinstance(transformed, (exp.Insert, exp.MultitableInserts)):
                    counts = [
                        int(cast(pyarrow.Scalar, column[0]).as_py()) for column in self._current_result.table.columns
                    ]
                    batch_counts = (
                        counts
                        if batch_counts is None
                        else [total + count for total, count in zip(batch_counts, counts, strict=True)]
                    )

        if batch_counts is not None:
            assert self._current_result is not None and self._sfqid and affected_count is not None
            result = self._current_result
            table = pyarrow.Table.from_arrays(
                [
                    pyarrow.array([count], type=column.type)
                    for count, column in zip(batch_counts, result.table.columns, strict=True)
                ],
                schema=result.table.schema,
            )
            self._store_result(
                CachedQueryResult(table, affected_count, result.columns, result.transformed), self._sfqid
            )
        elif affected_count is not None:
            self._rowcount = affected_count

        return self

    def fetchall(self) -> list[tuple] | list[dict]:
        if self._prefetch_hook is not None:
            self._prefetch_hook()
        if self._arrow_table is None:
            # mimic snowflake python connector error type
            raise TypeError("No open result set")
        return self.fetchmany(self._arrow_table.num_rows)

    def fetch_pandas_all(self, **kwargs: dict[str, Any]) -> pd.DataFrame:
        if self._prefetch_hook is not None:
            self._prefetch_hook()
        if self._arrow_table is None:
            # mimic snowflake python connector error type
            raise snowflake.connector.NotSupportedError("No open result set")
        return self._arrow_table.to_pandas()

    def fetchone(self) -> dict | tuple | None:
        result = self.fetchmany(1)
        return result[0] if result else None

    def fetchmany(self, size: int | None = None) -> list[tuple] | list[dict]:
        # https://peps.python.org/pep-0249/#fetchmany
        size = size or self._arraysize

        if self._prefetch_hook is not None:
            self._prefetch_hook()
        if self._arrow_table is None:
            # mimic snowflake python connector error type
            raise TypeError("No open result set")
        tslice = self._arrow_table.slice(offset=self._arrow_table_fetch_index or 0, length=size)

        if self._arrow_table_fetch_index is None:
            self._arrow_table_fetch_index = size
        else:
            self._arrow_table_fetch_index += size

        return tslice.to_pylist() if self._use_dict_result else list(_iter_arrow_tuples(tslice))

    def get_result_batches(self) -> list[ResultBatch] | None:
        if self._arrow_table is None:
            return None
        return [FakeResultBatch(self._use_dict_result, b) for b in self._arrow_table.to_batches(max_chunksize=1000)]

    @property
    def rowcount(self) -> int | None:
        return self._rowcount

    @property
    def sfqid(self) -> str | None:
        return self._sfqid

    @property
    def sqlstate(self) -> str | None:
        return self._sqlstate

    def _rewrite_with_params(
        self,
        command: str,
        params: Sequence[Any] | dict[Any, Any] | None = None,
    ) -> tuple[str, Sequence[Any] | dict[Any, Any] | None]:
        if params and self._conn._paramstyle in ("pyformat", "format"):
            # handle client-side in the same manner as the snowflake python connector

            def convert(param: Any) -> Any:  # noqa: ANN401
                return self._converter.quote(self._converter.escape(self._converter.to_snowflake(param)))

            if isinstance(params, dict):
                params = {k: convert(v) for k, v in params.items()}
            else:
                params = tuple(convert(v) for v in params)

            return command % params, None

        return command, params

    def _inline_variables(self, sql: str) -> str:
        return self._conn.variables.inline_variables(sql)


class FakeResultBatch(ResultBatch):
    def __init__(self, use_dict_result: bool, batch: pyarrow.RecordBatch):
        self._use_dict_result = use_dict_result
        self._batch = batch

    def create_iter(
        self, *args: Any, **kwargs: Any
    ) -> Iterator[dict | Exception] | Iterator[tuple | Exception] | Iterator[pyarrow.Table] | Iterator[pd.DataFrame]:
        if self._use_dict_result:
            return iter(self._batch.to_pylist())

        return _iter_arrow_tuples(self._batch)

    @property
    def rowcount(self) -> int:
        return self._batch.num_rows

    def to_pandas(self, *args: Any, **kwargs: Any) -> pd.DataFrame:
        return self._batch.to_pandas()

    def to_arrow(self, *args: Any, **kwargs: Any) -> pyarrow.Table:
        raise NotImplementedError()

    def populate_data(self, connection: SnowflakeConnection | None = None, **kwargs: Any) -> Self:
        raise NotImplementedError()


def _materialize_relation(relation: DuckDBPyRelation) -> tuple[pyarrow.Table, tuple[tuple[str, str], ...]]:
    # Arrow physical types alone lose DuckDB logical types such as JSON.
    decoded_names = [expr.decode_ident(col) for col in relation.columns]
    columns = tuple(zip(decoded_names, (str(type_) for type_ in relation.types), strict=True))
    table = relation.to_arrow_table()
    if decoded_names != table.column_names:
        table = table.rename_columns(decoded_names)
    return table, columns


def _affected_count(table: pyarrow.Table | None) -> int:
    assert table is not None
    return cast(pyarrow.Scalar, table.column(0)[0]).as_py()


def _first_row(table: pyarrow.Table | None) -> tuple | None:
    if table is None or table.num_rows == 0:
        return None
    return tuple(cast(pyarrow.Scalar, column[0]).as_py() for column in table.columns)


def _iter_arrow_tuples(table: pyarrow.Table | pyarrow.RecordBatch) -> Iterator[tuple]:
    # Read columns positionally; table.to_pylist() builds dicts and drops duplicate column names.
    return zip(*(column.to_pylist() for column in table.columns), strict=True)
