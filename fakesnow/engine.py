"""Core protocol-agnostic Snowflake execution engine (FakeSnow instance and Session)."""

from __future__ import annotations

import os
import re
import sys
import uuid
from collections import Counter
from collections.abc import Generator, Iterable, Sequence
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import duckdb
import pyarrow as pa
import snowflake.connector.errors
from sqlglot import Expr, exp
from sqlglot.errors import ParseError, TokenError

from fakesnow.backend import DuckDBInstance, DuckDBSession, describe_rows_to_columns, translate_errors
from fakesnow.catalog import Catalog, ColumnMetaIndex, global_init_sql
from fakesnow.copy_into import copy_into
from fakesnow.dialect import FakesnowDuckDB, parse_one, statement_type_of, syntax_error
from fakesnow.lowering import expand_create_table_as, lower_ast
from fakesnow.plan_types import refine_columns
from fakesnow.planner import (
    CopyIntoPlan,
    CreateDatabasePlan,
    CreateFileFormatPlan,
    CreateStagePlan,
    CreateUserPlan,
    DropStagePlan,
    ListStagePlan,
    NopPlan,
    Plan,
    PutStagePlan,
    ResultScanPlan,
    SetAutocommitPlan,
    SetTimeOutputFormatPlan,
    SetVariablePlan,
    ShowPlan,
    SqlPlan,
    SqlStep,
    TxPlan,
    UnsetVariablePlan,
    UseDatabasePlan,
    UseSchemaPlan,
    merge_operations,
    plan_statement,
)
from fakesnow.storage import StageStorage
from fakesnow.temporal import TEMPORAL_MACROS_SQL, time_output_strftime
from fakesnow.types import (
    Column,
    DescribeResult,
    QueryResult,
    SnowflakeType,
    StatementType,
    UploadSpec,
    normalize_ident,
)
from fakesnow.unload import unload, unload_destination

if TYPE_CHECKING:
    import pandas as pd

_STATUS_COLUMNS: tuple[Column, ...] = (Column("status", SnowflakeType.text()),)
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
    exp.Insert: (Column("number of rows inserted", SnowflakeType.fixed()),),
    exp.Update: (
        Column("number of rows updated", SnowflakeType.fixed()),
        Column("number of multi-joined rows updated", SnowflakeType.fixed()),
    ),
    exp.Delete: (Column("number of rows deleted", SnowflakeType.fixed()),),
}

_MERGE_ACTION_TO_OP = {"INSERT": "inserted", "UPDATE": "updated", "DELETE": "deleted"}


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
        self._meta_index = ColumnMetaIndex()
        self._backend = DuckDBInstance(init_sql=(global_init_sql(), TEMPORAL_MACROS_SQL))

    def open_session(
        self,
        database: str | None = None,
        schema: str | None = None,
        *,
        nop_regexes: list[str] | None = None,
        autocommit: bool = True,
    ) -> Session:
        """Open an isolated session backed by its own DuckDB cursor."""
        with self._backend.lock:
            return Session(
                self._backend.open_session(),
                self.results_cache,
                self.storage,
                self._meta_index,
                database=database,
                schema=schema,
                create_database=self.create_database_on_connect,
                create_schema=self.create_schema_on_connect,
                db_path=self.db_path,
                nop_regexes=nop_regexes or self.nop_regexes,
                autocommit=autocommit,
            )

    def close(self) -> None:
        try:
            self._backend.close()
        finally:
            self.storage.close()


class Session:
    """Protocol-agnostic Snowflake session: owns namespace, transactions, catalog, and SQL execution."""

    def __init__(
        self,
        duck: DuckDBSession,
        results_cache: dict[str, QueryResult],
        storage: StageStorage,
        meta_index: ColumnMetaIndex,
        *,
        database: str | None = None,
        schema: str | None = None,
        create_database: bool = True,
        create_schema: bool = True,
        db_path: str | os.PathLike | None = None,
        nop_regexes: list[str] | None = None,
        autocommit: bool = True,
    ) -> None:
        self._duck = duck
        self._is_closed = False
        # Logical Snowflake names (never PUA-encoded).
        self._database: str | None = normalize_ident(database) if database else None
        self._schema: str | None = normalize_ident(schema) if schema else None

        self.database_set = False
        self.schema_set = False
        self.db_path = Path(db_path) if db_path else None
        self.nop_regexes = nop_regexes
        self.variables: dict[str, Expr] = {}
        self.catalog = Catalog(duck.raw, meta_index)
        self.results_cache = results_cache
        self.storage = storage
        self._autocommit = autocommit
        self._in_transaction = False

        if create_database and self._database and not duck.has_database(self._database):
            if self.db_path and not os.path.isdir(self.db_path):
                raise NotADirectoryError(f"No such directory: '{self.db_path}'. Please ensure db_path exists.")

            duck.attach_database(self._database, db_path=self.db_path)
            self.catalog.init_database(self._duck, self._database)

        if create_schema and self._database and self._schema and not duck.has_schema(self._database, self._schema):
            duck.create_schema(self._database, self._schema)

        if self._database and self._schema and duck.has_schema(self._database, self._schema, exclude_main=True):
            duck.set_schema(self._database, self._schema)
            self.database_set = True
            self.schema_set = True
        elif self._database and duck.has_database(self._database):
            duck.set_schema(self._database, None)
            self.database_set = True

    @property
    def database(self) -> str | None:
        return self._database

    @property
    def schema(self) -> str | None:
        return self._schema

    @property
    def autocommit_enabled(self) -> bool:
        return self._autocommit

    def set_autocommit(self, mode: bool) -> None:
        self._commit_if_active()
        self._autocommit = mode

    def close(self) -> None:
        self._duck.raw.close()
        self._is_closed = True

    def is_closed(self) -> bool:
        return self._is_closed

    def interrupt(self) -> None:
        self._duck.raw.interrupt()

    def get_result(self, sfqid: str) -> QueryResult | None:
        return self.results_cache.get(sfqid)

    def _reset_schema(self) -> None:
        assert self._database is not None
        has_public = self._duck.has_exact_schema(self._database, "PUBLIC")
        self._duck.set_schema(self._database, "PUBLIC" if has_public else None)
        self._schema = "PUBLIC" if has_public else None
        self.schema_set = has_public

    def _commit_if_active(self) -> None:
        """Commit any active transaction (before DDL or autocommit changes)."""
        if self._in_transaction or not self._autocommit:
            self._duck.raw.commit()
            self._in_transaction = False

    def _begin_implicit_tx_if_needed(self) -> None:
        """Snowflake starts an implicit transaction for DML when AUTOCOMMIT is False."""
        if not self._autocommit and not self._in_transaction:
            self._duck.raw.begin()
            self._in_transaction = True

    def _plan(self, expression: Expr, params: Sequence[Any] | dict[Any, Any] | None = None) -> Plan:
        return plan_statement(
            expression,
            current_database=self._database,
            current_schema=self._schema,
            database_set=self.database_set,
            schema_set=self.schema_set,
            variables=self.variables,
            params=params,
        )

    def _lookup_result_scan(self, sfqid: str) -> QueryResult:
        if (source := self.results_cache.get(sfqid)) is None:
            raise snowflake.connector.errors.ProgrammingError(
                msg=f"Statement {sfqid} not found", errno=709, sqlstate="02000"
            )
        if source.is_put:
            raise snowflake.connector.errors.ProgrammingError(
                msg=f"Result for query {sfqid} has expired", errno=710, sqlstate="02000"
            )
        return source

    def _describe_columns(
        self, expression: Expr, params: Sequence[Any] | dict[Any, Any] | None = None
    ) -> tuple[str, tuple[Column, ...]]:
        """Describe a parsed query's output columns via DuckDB DESCRIBE without executing or caching it."""
        with _translate_plan_errors():
            plan = self._plan(expression, params)
            if isinstance(plan, ResultScanPlan):
                return str(uuid.uuid4()), self._lookup_result_scan(plan.sfqid).columns
            if not (isinstance(plan, SqlPlan) and plan.steps):
                raise NotImplementedError(expression.sql(dialect="snowflake"))

            transformed = lower_ast(
                plan.steps[-1].expression,
                current_database=self._database,
                current_schema=self._schema,
            )
            bound = self.catalog.prepare(transformed, self._database, self._schema, plan.params)
            sql = bound.expression.sql(dialect=FakesnowDuckDB)
            if not sql:
                raise NotImplementedError(bound.expression.sql(dialect="snowflake"))
            step_params = plan.params if bound.expression.find(exp.Placeholder) else None
            mat = self._duck.execute_relation(f"DESCRIBE {sql}", step_params, transformed=bound.expression)
            assert mat is not None
            rows = list(zip(*(col.to_pylist() for col in mat[0].columns), strict=True))
            cols = refine_columns(
                self._duck.raw,
                self.catalog,
                bound.expression,
                describe_rows_to_columns(rows),
                current_database=self._database,
                current_schema=self._schema,
            )
            return str(uuid.uuid4()), cols

    def describe(self, command: str) -> DescribeResult:
        """Describe a statement without executing it when possible (Snowflake describeOnly)."""
        expression = parse_one(command)
        stmt_type = statement_type_of(expression)
        sfqid: str | None = None
        cols: tuple[Column, ...] | None = None

        if static_cols := _DESCRIBE_COLUMNS.get(type(expression)):
            sfqid, cols = str(uuid.uuid4()), static_cols
        elif isinstance(expression, exp.Merge):
            sfqid = str(uuid.uuid4())
            cols = tuple(Column(f"number of rows {op}", SnowflakeType.fixed()) for op in merge_operations(expression))
        elif isinstance(expression, exp.Select):
            describe_expr = expression.transform(lambda e: exp.Null() if isinstance(e, exp.Placeholder) else e)
            sfqid, cols = self._describe_columns(describe_expr)

        return DescribeResult(
            sfqid=sfqid,
            statement_type=stmt_type,
            columns=cols,
            num_binds=len(list(expression.find_all(exp.Placeholder))),
            array_bind_supported=stmt_type == StatementType.INSERT,
        )

    def describe_query(
        self, command: str, params: Sequence[Any] | dict[Any, Any] | None = None
    ) -> tuple[str, tuple[Column, ...]]:
        """Describe a query's result columns via DESCRIBE (DB-API cursor.describe)."""
        return self._describe_columns(parse_one(command), params)

    def execute(
        self,
        command: str,
        params: Sequence[Any] | dict[Any, Any] | None = None,
    ) -> QueryResult | UploadSpec:
        """Parse and execute a single Snowflake SQL statement with already-decoded bindings."""
        if os.environ.get("FAKESNOW_DEBUG") == "snowflake":
            print(f"{command};params={params}" if params else f"{command};", file=sys.stderr)

        if self.nop_regexes and any(re.match(p, command, re.IGNORECASE) for p in self.nop_regexes):
            try:
                stmt_type = statement_type_of(parse_one(command))
            except (snowflake.connector.errors.ProgrammingError, TokenError) as e:
                if isinstance(e, snowflake.connector.errors.ProgrammingError) and e.errno == 8:
                    raise
                stmt_type = StatementType.UNKNOWN
            return self._cache(QueryResult.status(statement_type=stmt_type))

        return self._execute_parsed(parse_one(command), params)

    def _execute_parsed(
        self,
        expression: Expr,
        params: Sequence[Any] | dict[Any, Any] | None = None,
    ) -> QueryResult | UploadSpec:
        """Plan and execute an already-parsed Snowflake AST."""
        with _translate_plan_errors():
            return self._execute_plan(self._plan(expression, params))

    def _try_batch_insert(
        self,
        command: str,
        rows: Iterable[Any],
        *,
        is_batch: bool,
    ) -> tuple[QueryResult, int] | None:
        """Fast-path simple parameterized INSERT ... VALUES (?, ...) batches via Arrow."""
        if not isinstance(rows, Sequence) or len(rows) <= 1 or self.nop_regexes:
            return None

        expression = parse_one(command)

        if not (
            isinstance(expression, exp.Insert)
            and isinstance(expression.expression, exp.Values)
            and len(expression.expression.expressions) == 1
            and isinstance(row_tuple := expression.expression.expressions[0], exp.Tuple)
            and (num_cols := len(row_tuple.expressions))
            and all(isinstance(e, exp.Placeholder) and e.this is None for e in row_tuple.expressions)
            and sum(1 for _ in expression.find_all(exp.Placeholder)) == num_cols
        ):
            return None

        if any(not isinstance(row, (tuple, list)) or len(row) != num_cols for row in rows):
            return None

        try:
            columns = [pa.array([row[i] for row in rows]) for i in range(num_cols)]
        except (pa.ArrowException, OverflowError, TypeError, ValueError):
            return None
        if any(pa.types.is_nested(c.type) or pa.types.is_decimal256(c.type) for c in columns):
            return None

        batch_name = f"_FS_BATCH_{uuid.uuid4().hex.upper()}"
        expression.set("expression", exp.select(exp.Star()).from_(exp.table_(batch_name, db="main", catalog="temp")))
        self._duck.raw.register(batch_name, pa.Table.from_arrays(columns, names=[f"_c{i}" for i in range(num_cols)]))
        try:
            outcome = self._execute_parsed(expression)
        finally:
            self._duck.raw.unregister(batch_name)
        assert isinstance(outcome, QueryResult)
        if is_batch:
            outcome = self._cache(replace(outcome, is_batch=True))
        return outcome, outcome.rowcount

    def execute_batch(
        self,
        command: str,
        rows: Iterable[Any],
        *,
        aggregate_all_dml: bool = True,
        complete_local_puts: bool = False,
    ) -> tuple[QueryResult | UploadSpec | None, int | None]:
        """Execute a statement across a sequence of parameter sets."""
        if fast := self._try_batch_insert(command, rows, is_batch=aggregate_all_dml):
            return fast
        return self.execute_statements(
            ((command, p) for p in rows),
            aggregate_all_dml=aggregate_all_dml,
            complete_local_puts=complete_local_puts,
        )

    def execute_statements(
        self,
        statements: Iterable[tuple[str, Sequence[Any] | dict[Any, Any] | None]],
        *,
        aggregate_all_dml: bool = True,
        complete_local_puts: bool = False,
    ) -> tuple[QueryResult | UploadSpec | None, int | None]:
        """Execute a sequence of (command, params) pairs, aggregating DML counts."""
        batch_counts: list[int] | None = None
        affected_count: int | None = None
        last_result: QueryResult | None = None

        for command, p in statements:
            outcome = self.execute(command, p)
            if isinstance(outcome, UploadSpec):
                if complete_local_puts:
                    outcome = self.complete_local_put(outcome)
                else:
                    return outcome, affected_count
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
                replace(last_result, table=table, rowcount=affected_count, is_batch=aggregate_all_dml)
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
        self._duck.raw.register(df_view, df)
        try:
            outcome = self.execute(f"INSERT INTO {table_sql}({escaped_cols}) SELECT * FROM temp.main.{df_view}")
            assert isinstance(outcome, QueryResult)
            return outcome.rowcount
        finally:
            self._duck.raw.unregister(df_view)

    def _cache(self, result: QueryResult) -> QueryResult:
        self.results_cache[result.sfqid] = result
        return result

    def _cache_table(
        self, mat: tuple[pa.Table, tuple[Column, ...]] | None, statement_type: StatementType
    ) -> QueryResult:
        assert mat is not None
        table, columns = mat
        return self._cache(
            QueryResult(
                sfqid=str(uuid.uuid4()),
                statement_type=statement_type,
                columns=columns,
                table=table,
                rowcount=table.num_rows,
            )
        )

    def _execute_plan(self, plan: Plan) -> QueryResult | UploadSpec:
        match plan:
            case NopPlan(statement_type=stmt_type, commits_tx=commits_tx, message=message):
                if commits_tx:
                    self._commit_if_active()
                return self._cache(QueryResult.status(message, statement_type=stmt_type))

            case ResultScanPlan(sfqid=sfqid):
                source = self._lookup_result_scan(sfqid)
                return self._cache_table((source.table, source.columns), StatementType.SELECT)

            case SetVariablePlan(name=name, value=value):
                self.variables[name] = value
                return self._cache(QueryResult.status(statement_type=StatementType.UNKNOWN))

            case UnsetVariablePlan(name=name):
                self.variables.pop(name)
                return self._cache(QueryResult.status(statement_type=StatementType.UNKNOWN))

            case SetAutocommitPlan(enabled=enabled):
                self.set_autocommit(enabled)
                return self._cache(QueryResult.status(statement_type=StatementType.DDL))

            case SetTimeOutputFormatPlan(fmt=fmt):
                if fmt is None:
                    self._duck.raw.execute("RESET VARIABLE _fs_time_output_format")
                else:
                    self._duck.raw.execute("SET VARIABLE _fs_time_output_format = ?", [time_output_strftime(fmt)])
                return self._cache(QueryResult.status(statement_type=StatementType.DDL))

            case UseDatabasePlan(database=db):
                self._duck.set_schema(db, None)
                self._database = db
                self.database_set = True
                self._reset_schema()
                return self._cache(QueryResult.status(statement_type=StatementType.USE))

            case UseSchemaPlan(database=explicit_db, schema=schema):
                target_db = explicit_db or self._database
                assert target_db is not None
                self._duck.set_schema(target_db, schema)
                if explicit_db is not None:
                    self._database = explicit_db
                    self.database_set = True
                self._schema = schema
                self.schema_set = True
                return self._cache(QueryResult.status(statement_type=StatementType.USE))

            case TxPlan(action=action):
                return self._execute_tx(action)

            case CreateDatabasePlan(database=db, if_not_exists=if_not_exists):
                return self._execute_create_database(db, if_not_exists=if_not_exists)

            case CreateStagePlan():
                self._commit_if_active()
                msg = self.catalog.create_stage(
                    database=plan.database,
                    schema=plan.schema,
                    name=plan.name,
                    url=plan.url,
                    is_temp=plan.is_temp,
                    replace=plan.replace,
                    if_not_exists=plan.if_not_exists,
                    storage=self.storage,
                )
                return self._cache(QueryResult.status(msg, statement_type=StatementType.DDL))

            case DropStagePlan():
                msg = self.catalog.drop_stage(
                    database=plan.database,
                    schema=plan.schema,
                    name=plan.name,
                    if_exists=plan.if_exists,
                    storage=self.storage,
                    commit_tx=self._commit_if_active,
                )
                return self._cache(QueryResult.status(msg, statement_type=StatementType.DDL))

            case CreateFileFormatPlan():
                msg = self.catalog.create_file_format(
                    database=plan.database,
                    schema=plan.schema,
                    name=plan.name,
                    format_type=plan.format_type,
                    options=plan.options,
                    comment=plan.comment,
                    replace=plan.replace,
                    if_not_exists=plan.if_not_exists,
                )
                return self._cache(QueryResult.status(msg, statement_type=StatementType.DDL))

            case CreateUserPlan(name=name):
                self._commit_if_active()
                msg = self.catalog.create_user(name)
                return self._cache(QueryResult.status(msg, statement_type=StatementType.DDL))

            case ListStagePlan():
                storage_name = self.catalog.resolve_stage_storage(plan.database, plan.schema, plan.stage_name)
                mat = self._duck.execute_relation(self.storage.list_stage_files_sql(storage_name))
                return self._cache_table(mat, StatementType.UNKNOWN)

            case PutStagePlan():
                storage_name = self.catalog.resolve_stage_storage(plan.database, plan.schema, plan.stage_name)
                directory = self.storage.internal_dir(storage_name, plan.stage_path)
                sfqid = str(uuid.uuid4())
                # Cache placeholder marked is_put so RESULT_SCAN/monitoring/get_result reject PUT cleanly.
                self._cache(QueryResult.status(sfqid=sfqid, statement_type=StatementType.UNKNOWN, is_put=True))
                return UploadSpec(
                    sfqid=sfqid,
                    stage_name=f"{plan.database}.{plan.schema}.{plan.stage_name}",
                    directory=directory,
                    source=plan.source,
                    auto_compress=plan.auto_compress,
                )

            case CopyIntoPlan(expression=copy_expr, params=copy_params, unload_step=unload_step):
                return self._execute_copy_into(copy_expr, copy_params, unload_step)

            case ShowPlan(expression=show_expr, params=show_params):
                return self._execute_show(show_expr, show_params)

            case SqlPlan(statement_type=stmt_type, steps=steps, params=sql_params):
                last: QueryResult | None = None
                for step in steps:
                    last = self._execute_sql_step(step, sql_params, statement_type=stmt_type)
                assert last is not None
                return last

    def _execute_tx(self, action: str) -> QueryResult:
        try:
            if action == "begin":
                self._duck.raw.begin()
                self._in_transaction = True
            elif action == "commit":
                self._duck.raw.commit()
                self._in_transaction = False
            else:
                self._duck.raw.rollback()
                self._in_transaction = False
        except duckdb.TransactionException as e:
            if "cannot rollback - no transaction is active" in str(
                e
            ) or "cannot commit - no transaction is active" in str(e):
                self._in_transaction = False
            else:
                raise
        return self._cache(QueryResult.status(statement_type=StatementType.TCL))

    def _execute_create_database(self, logical_db: str, *, if_not_exists: bool) -> QueryResult:
        self._commit_if_active()
        if not (if_not_exists and self._duck.has_database(logical_db)):
            self._duck.attach_database(logical_db, db_path=self.db_path)
            self.catalog.init_database(self._duck, logical_db)
        return self._cache(QueryResult.status(f"Database {logical_db} successfully created."))

    def _execute_show(self, show_expr: Expr, params: list[Any] | dict[Any, Any] | None = None) -> QueryResult:
        query = self.catalog.build_show_query(show_expr, self._database, self._schema, params)
        if query.bind_expr is not None:
            bound = self.catalog.prepare(query.bind_expr, self._database, self._schema)
            sql = bound.expression.sql(dialect=FakesnowDuckDB)
            mat = self._duck.execute_relation(sql, transformed=bound.expression)
        else:
            mat = self._duck.execute_relation(query.sql, list(query.params) if query.params else None)
        return self._cache_table(mat, StatementType.SHOW)

    def _execute_copy_into(
        self, expression: exp.Copy, params: list[Any] | dict[Any, Any] | None, unload_step: SqlStep | None
    ) -> QueryResult:
        if destination := unload_destination(expression):
            assert unload_step is not None
            return self._cache(
                unload(
                    self._duck.raw,
                    self.catalog,
                    self.storage,
                    self._database,
                    self._schema,
                    expression,
                    destination,
                    params,
                    unload_step,
                )
            )

        transformed = lower_ast(expression, current_database=self._database, current_schema=self._schema)
        assert isinstance(transformed, exp.Copy)
        bound = self.catalog.prepare(transformed, self._database, self._schema)
        assert isinstance(bound.expression, exp.Copy) and bound.target is not None

        self._begin_implicit_tx_if_needed()
        with translate_errors(transformed=bound.expression):
            result = copy_into(
                self._duck.raw,
                self._database,
                self._schema,
                bound.expression,
                self.catalog,
                bound.target,
                self.storage,
                params,
            )
        bound.commit(in_transaction=self._in_transaction)
        return self._cache(result)

    def _execute_sql_step(
        self,
        step: SqlStep,
        params: list[Any] | dict[Any, Any] | None,
        *,
        statement_type: StatementType,
    ) -> QueryResult:
        if step.is_ddl:
            self._commit_if_active()

        transformed = lower_ast(step.expression, current_database=self._database, current_schema=self._schema)
        bound = self.catalog.prepare(transformed, self._database, self._schema, params)
        status_message = bound.status_message or step.status_message

        if bound.no_op:
            bound.commit(in_transaction=self._in_transaction)
            return self._cache(QueryResult.status(status_message, statement_type=statement_type))

        def _describe_select_columns(select: Expr) -> list[str]:
            desc_params = params if select.find(exp.Placeholder) else None
            desc_sql = f"DESCRIBE {select.sql(dialect=FakesnowDuckDB)}"
            return self._duck.describe_column_names(desc_sql, desc_params, transformed=bound.expression)

        transformed = expand_create_table_as(bound.expression, _describe_select_columns)
        sql = transformed.sql(dialect=FakesnowDuckDB)
        if not sql:
            raise NotImplementedError(transformed.sql(dialect="snowflake"))
        if transformed.find(exp.Select):
            sql = step.seeded_sql(sql)

        if step.is_dml:
            self._begin_implicit_tx_if_needed()

        step_params = params if transformed.find(exp.Placeholder) else None
        mat = self._duck.execute_relation(sql, step_params, transformed=transformed)
        bound.commit(in_transaction=self._in_transaction)

        if step.switch_to_schema is not None:
            db, sc = step.switch_to_schema
            self._duck.set_schema(db, sc)
            self._database = db
            self.database_set = True
            self._schema = sc
            self.schema_set = True

        if step.dropped_schema is not None and self.schema_set:
            dropped_db, dropped_sc = step.dropped_schema
            if dropped_db == self._database and dropped_sc == self._schema:
                self._reset_schema()

        if step.result_kind == "status":
            return self._cache(QueryResult.status(status_message, statement_type=statement_type))

        if step.result_kind == "insert":
            return self._cache(
                QueryResult.dml_counts(
                    [("number of rows inserted", _affected_count(mat))], statement_type=statement_type
                )
            )

        if step.result_kind == "update":
            return self._cache(
                QueryResult.dml_counts(
                    [("number of rows updated", _affected_count(mat)), ("number of multi-joined rows updated", 0)],
                    statement_type=statement_type,
                )
            )

        if step.result_kind == "delete":
            return self._cache(
                QueryResult.dml_counts(
                    [("number of rows deleted", _affected_count(mat))], statement_type=statement_type
                )
            )

        if step.result_kind == "merge":
            assert mat is not None
            if len(step.merge_ops) == 1:
                counts = [(f"number of rows {step.merge_ops[0]}", _affected_count(mat))]
            else:
                table, _ = mat
                action_counts = Counter(
                    _MERGE_ACTION_TO_OP[action]
                    for action in table.column(0).to_pylist()
                    if action in _MERGE_ACTION_TO_OP
                )
                counts = [(f"number of rows {op}", action_counts[op]) for op in step.merge_ops]
            return self._cache(QueryResult.dml_counts(counts, statement_type=statement_type))

        if step.result_kind == "describe_table":
            mat = self._duck.execute_relation(self.catalog.describe_sql(bound, self._database, self._schema))
        elif mat is not None:
            table, cols = mat
            cols = refine_columns(
                self._duck.raw,
                self.catalog,
                transformed,
                cols,
                current_database=self._database,
                current_schema=self._schema,
            )
            mat = (table, cols)

        return self._cache_table(mat, statement_type)


@contextmanager
def _translate_plan_errors() -> Generator[None]:
    try:
        yield
    except ParseError as e:
        raise syntax_error(e) from None
    except NotImplementedError as e:
        msg = f"{e} not implemented. Please raise an issue via https://github.com/tekumara/fakesnow/issues/new"
        raise snowflake.connector.errors.ProgrammingError(msg=msg, errno=9999, sqlstate="99999") from e


def _affected_count(mat: tuple[pa.Table, tuple[Column, ...]] | None) -> int:
    assert mat is not None
    table, _ = mat
    return int(cast(pa.Scalar, table.column(0)[0]).as_py())
