"""Python DB-API and Pandas adapter emulating snowflake-connector-python over engine.Session."""

from __future__ import annotations

import importlib
import json
import struct
from collections.abc import Callable, Iterable, Iterator, Sequence
from types import TracebackType
from typing import TYPE_CHECKING, Any, Literal, Self, cast

import pyarrow as pa
import snowflake.connector
import snowflake.connector.errors
from snowflake.connector.cursor import DictCursor, ResultMetadata, SnowflakeCursor
from snowflake.connector.result_batch import ResultBatch
from sqlglot import Expr, exp

from fakesnow.dialect import parse
from fakesnow.engine import FakeSnow, Session
from fakesnow.types import QueryResult, UploadSpec
from fakesnow.wire.codec import columns_to_result_metadata

if TYPE_CHECKING:
    import numpy as np
    import pandas as pd
    from snowflake.connector import SnowflakeConnection

try:  # Connector 5.x
    _Converter = importlib.import_module("snowflake.connector._internal.binding_converters").ClientSideBindingConverter
except ModuleNotFoundError as e:  # Connector 4.x
    if e.name not in {"snowflake.connector._internal", "snowflake.connector._internal.binding_converters"}:
        raise
    _Converter = importlib.import_module("snowflake.connector.converter").SnowflakeConverter  # ty: ignore[missing-attribute]


CopyResult = tuple[
    str,
    str,
    int,
    int,
    int,
    int,
    str | None,
    int | None,
    int | None,
    str | None,
]

WritePandasResult = tuple[
    bool,
    int,
    int,
    Sequence[CopyResult],
]


class FakeSnowflakeConnection:
    """Thin snowflake-connector-python Connection facade over engine.Session."""

    def __init__(self, session: Session, *, paramstyle: str | None = None) -> None:
        self.session = session
        self.paramstyle = paramstyle or snowflake.connector.paramstyle

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        if not self.session.autocommit_enabled:
            if exc_tb is None:
                self.commit()
            else:
                self.rollback()
        self.close()

    def autocommit(self, mode: bool) -> None:
        self.session.set_autocommit(mode)

    def close(self, retry: bool = True) -> None:
        self.session.close()

    def commit(self) -> None:
        self.session.commit()

    def rollback(self) -> None:
        self.session.rollback()

    def cursor(self, cursor_class: type[SnowflakeCursor] = SnowflakeCursor) -> FakeSnowflakeCursor:
        return FakeSnowflakeCursor(
            session=self.session,
            paramstyle=self.paramstyle,
            use_dict_result=cursor_class == DictCursor,
        )

    def execute_string(
        self,
        sql_text: str,
        remove_comments: bool = False,
        return_cursors: bool = True,
        cursor_class: type[SnowflakeCursor] = SnowflakeCursor,
        **kwargs: Any,
    ) -> Iterable[FakeSnowflakeCursor]:
        cursors = [
            self.cursor(cursor_class).execute_parsed(e)
            for e in parse(sql_text)
            if e and not isinstance(e, exp.Semicolon)
        ]
        return cursors if return_cursors else []

    def is_closed(self) -> bool:
        return self.session.is_closed()

    @property
    def database(self) -> str | None:
        return self.session.database

    @property
    def schema(self) -> str | None:
        return self.session.schema


class FakeSnowflakeCursor:
    """Thin DB-API cursor facade over engine.Session."""

    def __init__(
        self,
        session: Session,
        *,
        paramstyle: str,
        use_dict_result: bool = False,
    ) -> None:
        self._session = session
        self._paramstyle = paramstyle
        self._use_dict_result = use_dict_result
        self._result: QueryResult | None = None
        self._fetch_index = 0
        self._rowcount_override: int | None = None
        self._sqlstate: str | None = None
        self._arraysize = 1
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
        self._result = None
        self._fetch_index = 0
        self._rowcount_override = None
        return True

    def describe(self, command: str, *args: Any, **kwargs: Any) -> list[ResultMetadata]:
        params = args[0] if args else kwargs.get("params")
        command, params = self._rewrite_with_params(command, params)
        try:
            self._sqlstate = None
            return columns_to_result_metadata(self._session.describe_query(command, params))
        except snowflake.connector.errors.ProgrammingError as e:
            self._sqlstate = e.sqlstate
            raise

    @property
    def description(self) -> list[ResultMetadata] | None:
        if self._result is None:
            return None
        return columns_to_result_metadata(self._result.columns)

    def execute(
        self,
        command: str,
        params: Sequence[Any] | dict[Any, Any] | None = None,
        *args: Any,
        **kwargs: Any,
    ) -> FakeSnowflakeCursor:
        self._sqlstate = None
        self._prefetch_hook = None
        self._result = None
        self._fetch_index = 0
        self._rowcount_override = None

        command, params = self._rewrite_with_params(command, params)
        try:
            outcome = self._session.execute(command, params)
            if isinstance(outcome, UploadSpec):
                outcome = self._session.complete_local_put(outcome)
            self._result = outcome
            return self
        except snowflake.connector.errors.ProgrammingError as e:
            self._sqlstate = e.sqlstate
            raise

    def execute_parsed(self, expression: Expr) -> FakeSnowflakeCursor:
        self._sqlstate = None
        self._prefetch_hook = None
        self._result = None
        self._fetch_index = 0
        self._rowcount_override = None
        try:
            outcome = self._session.execute_parsed(expression)
            if isinstance(outcome, UploadSpec):
                outcome = self._session.complete_local_put(outcome)
            self._result = outcome
            return self
        except snowflake.connector.errors.ProgrammingError as e:
            self._sqlstate = e.sqlstate
            raise

    def execute_async(
        self,
        command: str,
        params: Sequence[Any] | dict[Any, Any] | None = None,
        *args: Any,
        **kwargs: Any,
    ) -> FakeSnowflakeCursor:
        return self.execute(command, params, *args, **kwargs)

    def executemany(
        self,
        command: str,
        seqparams: Sequence[Any] | dict[str, Any],
        **kwargs: Any,
    ) -> FakeSnowflakeCursor:
        if isinstance(seqparams, dict):
            raise NotImplementedError("executemany dict params")

        self._sqlstate = None
        self._prefetch_hook = None
        self._result = None
        self._fetch_index = 0
        self._rowcount_override = None

        try:
            if self._paramstyle in ("pyformat", "format"):
                # Client-side format interpolation produces a distinct SQL string per row.
                batch_counts: list[int] | None = None
                affected_count: int | None = None
                last_result: QueryResult | None = None
                for p in seqparams:
                    rewritten, bound = self._rewrite_with_params(command, p)
                    outcome = self._session.execute(rewritten, bound)
                    if isinstance(outcome, UploadSpec):
                        outcome = self._session.complete_local_put(outcome)
                    last_result = outcome
                    if outcome.statement_type.is_dml:
                        affected_count = (affected_count or 0) + outcome.rowcount
                        if outcome.statement_type.name in {"INSERT", "MULTI_INSERT"}:
                            counts = [int(cast(pa.Scalar, column[0]).as_py()) for column in outcome.table.columns]
                            batch_counts = (
                                counts
                                if batch_counts is None
                                else [t + c for t, c in zip(batch_counts, counts, strict=True)]
                            )
                if batch_counts is not None and last_result is not None and affected_count is not None:
                    table = pa.Table.from_arrays(
                        [
                            pa.array([count], type=column.type)
                            for count, column in zip(batch_counts, last_result.table.columns, strict=True)
                        ],
                        schema=last_result.table.schema,
                    )
                    combined = QueryResult(
                        sfqid=last_result.sfqid,
                        statement_type=last_result.statement_type,
                        columns=last_result.columns,
                        table=table,
                        rowcount=affected_count,
                    )
                    self._session.results_cache[combined.sfqid] = combined
                    self._result = combined
                else:
                    self._result = last_result
                    self._rowcount_override = affected_count
            else:
                result, affected_count = self._session.execute_batch(command, seqparams, aggregate_all_dml=False)
                self._result = result
                self._rowcount_override = affected_count
            return self
        except snowflake.connector.errors.ProgrammingError as e:
            self._sqlstate = e.sqlstate
            raise

    def get_results_from_sfqid(self, sfqid: str) -> None:
        def prefetch() -> None:
            result = self._session.get_result(sfqid)
            if result is None:
                raise snowflake.connector.errors.DatabaseError(
                    "Cannot retrieve data on the status of this query. "
                    "No information returned from server for query '{}'"
                )
            if result.is_put:
                raise snowflake.connector.errors.ProgrammingError(msg="Result not found", errno=612, sqlstate="02000")
            self._result = result
            self._fetch_index = 0
            self._rowcount_override = None
            self._prefetch_hook = None

        self._prefetch_hook = prefetch

    def fetchall(self) -> list[tuple] | list[dict]:
        if self._prefetch_hook is not None:
            self._prefetch_hook()
        if self._result is None:
            raise TypeError("No open result set")
        return self.fetchmany(self._result.table.num_rows)

    def fetch_pandas_all(self, **kwargs: Any) -> pd.DataFrame:
        if self._prefetch_hook is not None:
            self._prefetch_hook()
        if self._result is None:
            raise snowflake.connector.NotSupportedError("No open result set")
        return self._result.table.to_pandas()

    def fetchone(self) -> dict | tuple | None:
        result = self.fetchmany(1)
        return result[0] if result else None

    def fetchmany(self, size: int | None = None) -> list[tuple] | list[dict]:
        size = size or self._arraysize
        if self._prefetch_hook is not None:
            self._prefetch_hook()
        if self._result is None:
            raise TypeError("No open result set")

        tslice = self._result.table.slice(offset=self._fetch_index, length=size)
        self._fetch_index += size
        return tslice.to_pylist() if self._use_dict_result else list(_iter_arrow_tuples(tslice))

    def get_result_batches(self) -> list[ResultBatch] | None:
        if self._result is None:
            return None
        return [FakeResultBatch(self._use_dict_result, b) for b in self._result.table.to_batches(max_chunksize=1000)]

    @property
    def rowcount(self) -> int | None:
        if self._rowcount_override is not None:
            return self._rowcount_override
        return self._result.rowcount if self._result is not None else None

    @property
    def sfqid(self) -> str | None:
        return self._result.sfqid if self._result is not None else None

    @property
    def sqlstate(self) -> str | None:
        return self._sqlstate

    def _rewrite_with_params(
        self,
        command: str,
        params: Sequence[Any] | dict[Any, Any] | None = None,
    ) -> tuple[str, Sequence[Any] | dict[Any, Any] | None]:
        if params and self._paramstyle in ("pyformat", "format"):

            def convert(param: Any) -> Any:  # noqa: ANN401
                return self._converter.quote(self._converter.escape(self._converter.to_snowflake(param)))

            if isinstance(params, dict):
                converted: Any = {k: convert(v) for k, v in params.items()}
            else:
                converted = tuple(convert(v) for v in params)

            return command % converted, None

        return command, params


class FakeResultBatch(ResultBatch):
    def __init__(self, use_dict_result: bool, batch: pa.RecordBatch) -> None:
        self._use_dict_result = use_dict_result
        self._batch = batch

    def create_iter(
        self, *args: Any, **kwargs: Any
    ) -> Iterator[dict | Exception] | Iterator[tuple | Exception] | Iterator[pa.Table] | Iterator[pd.DataFrame]:
        if self._use_dict_result:
            return iter(self._batch.to_pylist())
        return _iter_arrow_tuples(self._batch)

    @property
    def rowcount(self) -> int:
        return self._batch.num_rows

    def to_pandas(self, *args: Any, **kwargs: Any) -> pd.DataFrame:
        return self._batch.to_pandas()

    def to_arrow(self, *args: Any, **kwargs: Any) -> pa.Table:
        raise NotImplementedError()

    def populate_data(self, connection: SnowflakeConnection | None = None, **kwargs: Any) -> Self:
        raise NotImplementedError()


def _iter_arrow_tuples(table: pa.Table | pa.RecordBatch) -> Iterator[tuple]:
    return zip(*(column.to_pylist() for column in table.columns), strict=True)


def connect_dbapi(
    fs: FakeSnow,
    database: str | None = None,
    schema: str | None = None,
    nop_regexes: list[str] | None = None,
    **kwargs: Any,
) -> FakeSnowflakeConnection:
    """Create a FakeSnowflakeConnection backed by a new engine.Session."""
    session = fs.open_session(
        database=database,
        schema=schema,
        nop_regexes=nop_regexes,
        autocommit=kwargs.get("autocommit", True),
    )
    return FakeSnowflakeConnection(session, paramstyle=kwargs.get("paramstyle"))


def sql_type(dtype: np.dtype | pd.api.extensions.ExtensionDtype, *, use_logical_type: bool = False) -> str:
    import pandas as pd

    if pd.api.types.is_bool_dtype(dtype):
        return "BOOLEAN"
    if pd.api.types.is_integer_dtype(dtype):
        return "NUMBER"
    if str(dtype) == "float16":
        if not use_logical_type:
            return "BINARY"
    elif pd.api.types.is_float_dtype(dtype):
        return "FLOAT"
    elif pd.api.types.is_string_dtype(dtype):
        return "VARCHAR"
    elif isinstance(dtype, pd.CategoricalDtype):
        return sql_type(dtype.categories.dtype, use_logical_type=use_logical_type)
    elif use_logical_type and pd.api.types.is_datetime64_any_dtype(dtype):
        return "TIMESTAMP_LTZ" if isinstance(dtype, pd.DatetimeTZDtype) else "TIMESTAMP_NTZ"
    elif use_logical_type and _is_time(dtype):
        return "TIME"

    raise NotImplementedError(f"sql_type {dtype=} {use_logical_type=}")


def _is_time(dtype: np.dtype | pd.api.extensions.ExtensionDtype) -> bool:
    import pandas as pd

    return isinstance(dtype, pd.ArrowDtype) and pa.types.is_time(dtype.pyarrow_dtype)


def write_pandas(
    conn: FakeSnowflakeConnection,
    df: pd.DataFrame,
    table_name: str,
    database: str | None = None,
    schema: str | None = None,
    chunk_size: int | None = None,
    compression: str = "gzip",
    on_error: str = "abort_statement",
    parallel: int = 4,
    quote_identifiers: bool = True,
    auto_create_table: bool = False,
    create_temp_table: bool = False,
    overwrite: bool = False,
    table_type: Literal["", "temp", "temporary", "transient"] = "",
    use_logical_type: bool | None = None,
    **kwargs: Any,
) -> WritePandasResult:
    def _sf_ident(ident: str) -> str:
        return f'"{ident}"' if quote_identifiers else ident

    name = ".".join(_sf_ident(part) for part in (database, schema, table_name) if part)

    if auto_create_table:
        cols = [
            f"{_sf_ident(str(c))} {sql_type(t, use_logical_type=bool(use_logical_type))}"
            for c, t in df.dtypes.to_dict().items()
        ]
        if overwrite:
            conn.cursor().execute(f"DROP TABLE IF EXISTS {name}")
        conn.cursor().execute(f"CREATE TABLE IF NOT EXISTS {name} ({','.join(cols)})")
    elif overwrite:
        conn.cursor().execute(f"TRUNCATE TABLE {name}")

    count = _insert_df(conn, df, name, _sf_ident)
    mock_copy_results = [("fakesnow/file0.txt", "LOADED", count, count, 1, 0, None, None, None, None)]
    return (True, len(mock_copy_results), count, mock_copy_results)


def _insert_df(
    conn: FakeSnowflakeConnection,
    df: pd.DataFrame,
    table_name: str,
    fmt_ident: Callable[[str], str],
) -> int:
    import pandas as pd

    df = df.copy()
    for col in df.select_dtypes(include=["float16"]).columns:
        df[col] = df[col].map(lambda value: struct.pack("<e", value) if pd.notna(value) else None)

    object_cols = df.select_dtypes(include=["object"]).columns
    for col in object_cols:
        df[col] = df[col].apply(lambda x: json.dumps(x) if isinstance(x, (dict, list)) else x)

    escaped_cols = ",".join(fmt_ident(str(col)) for col in df.columns.to_list())
    return conn.session.insert_dataframe(table_name, escaped_cols, df)
