from __future__ import annotations

import datetime
from collections.abc import Sequence
from dataclasses import dataclass, field
from enum import Enum
from glob import escape as glob_escape
from typing import TYPE_CHECKING, Any, Protocol, cast
from urllib.parse import urlparse, urlunparse

import duckdb
import snowflake.connector.errors
from duckdb import DuckDBPyConnection
from sqlglot import Expr, exp

import fakesnow.backend as backend
import fakesnow.transforms.stage as stage
from fakesnow.backend import decode_ident, encode_ident
from fakesnow.params import MutableParams, pop_qmark_param
from fakesnow.session_catalog import LoadHistoryRecord
from fakesnow.storage import StageStorage, is_table_stage
from fakesnow.transforms.file_format import lookup_file_format
from fakesnow.transforms.options import parse_options
from fakesnow.types import Column, QueryResult, SnowflakeType, StatementType

if TYPE_CHECKING:
    from fakesnow.session_catalog import ResolvedTable, SessionCatalog

Params = Sequence[Any] | dict[Any, Any]


_COPY_RESULT_COLUMNS = (
    Column("file", SnowflakeType.text()),
    Column("status", SnowflakeType.text()),
    Column("rows_parsed", SnowflakeType.fixed()),
    Column("rows_loaded", SnowflakeType.fixed()),
    Column("error_limit", SnowflakeType.fixed()),
    Column("errors_seen", SnowflakeType.fixed()),
    Column("first_error", SnowflakeType.text()),
    Column("first_error_line", SnowflakeType.fixed()),
    Column("first_error_character", SnowflakeType.fixed()),
    Column("first_error_column_name", SnowflakeType.text()),
)


def copy_into(
    duck_conn: DuckDBPyConnection,
    current_database: str | None,
    current_schema: str | None,
    expr: exp.Copy,
    table_stages: stage.TableStages,
    catalog: SessionCatalog,
    target: ResolvedTable,
    storage: StageStorage,
    params: MutableParams | None = None,
) -> QueryResult:
    cparams = _params(
        expr, params, duck_conn=duck_conn, current_database=current_database, current_schema=current_schema
    )

    table = _extract_table(expr.this)
    from_source = _from_source(expr)
    source = (
        stage_url_from_var(
            from_source[1:],
            duck_conn,
            current_database,
            current_schema,
            table_stages,
            target,
            storage,
        )
        if from_source.startswith("@")
        else from_source
    )
    urls = _source_urls(source, cparams.files) if cparams.files else _source_glob(source, duck_conn, storage)
    if not cparams.files and not cparams.force:
        # Without an explicit FILES=(...) list, Snowflake silently omits already-loaded files
        # and reports 0 files processed if none remain.
        urls = [url for url in urls if not catalog.has_loaded_file(target, url)]
    if not urls:
        return QueryResult.status(
            "Copy executed with 0 files processed.", statement_type=StatementType.COPY, transformed=expr
        )

    parquet_info = None
    if isinstance(cparams.file_format, ReadParquet):
        from_ = expr.args["files"][0]
        if not isinstance(from_, exp.Subquery):
            if cparams.match_by_column_name != MatchByColumnName.NONE:
                target_cols = _get_table_columns(table, duck_conn, current_database, target.schema)
                parquet_columns = {url: _get_parquet_column_names(url, duck_conn, storage) for url in urls}
                parquet_info = ParquetLoadInfo(parquet_columns, target_columns=target_cols)
            else:
                # Parquet without MATCH_BY_COLUMN_NAME or subquery requires a single VARIANT column
                columns = _describe_table(table, duck_conn, current_database, target.schema)
                is_single_variant = len(columns) == 1 and columns[0][1] == "JSON"
                if not is_single_variant:
                    raise snowflake.connector.errors.ProgrammingError(
                        msg="SQL compilation error:\nPARQUET file format can produce one and only one column of type variant, object, or array. Load data into separate columns using the MATCH_BY_COLUMN_NAME copy option or copy with transformation.",  # noqa: E501
                        errno=2019,
                        sqlstate="0A000",
                    )
                parquet_columns = {url: _get_parquet_column_names(url, duck_conn, storage) for url in urls}
                parquet_info = ParquetLoadInfo(parquet_columns, is_single_variant=True)

    inserts = _inserts(expr, cparams, urls, storage, parquet_info)

    histories: list[LoadHistoryRecord] = []
    load_time = datetime.datetime.now(datetime.UTC).isoformat()
    try:
        for i, url in zip(inserts, urls, strict=False):
            # Check if file has been loaded into this table before
            if catalog.has_loaded_file(target, url) and not cparams.force:
                affected_count = 0
                status = "LOAD_SKIPPED"
                error_limit = None
                error_count = 1
                first_error_message = "File was loaded before."
            else:
                sql = i.sql(dialect="duckdb")
                backend.log_sql(sql, params)
                duck_conn.execute(sql, params)
                (affected_count,) = duck_conn.fetchall()[0]
                status = "LOADED"
                error_limit = 1
                error_count = 0
                first_error_message = None
                path = storage.file_path(url)
                if cparams.purge:
                    storage.remove_file(path)

            history = LoadHistoryRecord(
                schema_name=decode_ident(target.schema),
                file_name=url,
                table_name=decode_ident(target.table),
                last_load_time=load_time,
                status=status,
                row_count=affected_count,
                row_parsed=affected_count,
                first_error_message=first_error_message,
                first_error_line_number=None,
                first_error_character_position=None,
                first_error_col_name=None,
                error_count=error_count,
                error_limit=error_limit,
            )
            histories.append(history)

        if insert_histories := [h for h in histories if h.status != "LOAD_SKIPPED"]:
            catalog.record_load_history(target, insert_histories)

        rows = [
            (
                _result_file_name(h.file_name, storage),
                h.status,
                h.row_parsed,
                h.row_count,
                h.error_limit,
                h.error_count,
                h.first_error_message,
                h.first_error_line_number,
                h.first_error_character_position,
                h.first_error_col_name,
            )
            for h in histories
        ]
        return QueryResult.from_rows(
            _COPY_RESULT_COLUMNS,
            rows,
            statement_type=StatementType.COPY,
            transformed=expr,
        )
    except duckdb.HTTPException as e:
        raise snowflake.connector.errors.ProgrammingError(msg=e.args[0], errno=91016, sqlstate="22000") from None
    except duckdb.ConversionException as e:
        raise snowflake.connector.errors.ProgrammingError(msg=e.args[0], errno=100038, sqlstate="22018") from None


def _result_file_name(url: str, storage: StageStorage) -> str:
    path = storage.file_path(url)
    return storage.internal_file_name(path) if storage.is_internal(path) else url


def _extract_table(target: Expr) -> exp.Table:
    """Extract the Table node from a COPY INTO target (which may be Table or Schema)."""
    if isinstance(target, exp.Table):
        return target
    if isinstance(target, exp.Schema) and isinstance(target.this, exp.Table):
        return target.this
    raise AssertionError(f"copy into {target.__class__} is not Table or Schema")


def _describe_table(
    table: exp.Table,
    duck_conn: DuckDBPyConnection,
    current_database: str | None,
    current_schema: str | None,
) -> list[tuple[str, str]]:
    """Get (column_name, data_type) pairs for a table via DESCRIBE."""
    catalog = table.catalog or current_database
    schema = table.db or current_schema
    qualified_name = exp.Table(
        catalog=exp.Identifier(this=catalog, quoted=True) if catalog else None,
        db=exp.Identifier(this=schema, quoted=True) if schema else None,
        this=exp.Identifier(this=table.name, quoted=True),
    ).sql(dialect="duckdb")

    result = duck_conn.execute(f"DESCRIBE {qualified_name}").fetchall()
    return [(decode_ident(row[0]), row[1]) for row in result]


def _get_table_columns(
    table: exp.Table,
    duck_conn: DuckDBPyConnection,
    current_database: str | None,
    current_schema: str | None,
) -> list[str]:
    """Get column names for a table."""
    columns = _describe_table(table, duck_conn, current_database, current_schema)
    return [col[0] for col in columns]


def _params(
    expr: exp.Copy,
    params: MutableParams | None = None,
    duck_conn: DuckDBPyConnection | None = None,
    current_database: str | None = None,
    current_schema: str | None = None,
) -> CopyParams:
    files: list[str] = []
    file_format: FileTypeHandler | None = None
    force = False
    purge = False
    on_error = "ABORT_STATEMENT"
    match_by_column_name = MatchByColumnName.NONE

    cparams = CopyParams()
    for param in cast(list[exp.CopyParameter], expr.args.get("params", [])):
        assert isinstance(param.this, exp.Var), f"{param.this.__class__} is not a Var"
        var = param.this.name.upper()
        if var == "FILE_FORMAT":
            if file_format:
                raise ValueError(cparams)

            options = parse_options(param.expressions)
            if format_name := options.pop("FORMAT_NAME", None):
                # other options in the same FILE_FORMAT clause override the named format's settings
                assert duck_conn, "duck_conn is required to resolve FORMAT_NAME"
                options = {
                    **lookup_file_format(duck_conn, str(format_name), current_database, current_schema),
                    **options,
                }

            # Snowflake defaults to CSV when FILE_FORMAT omits TYPE.
            var_type = str(options.get("TYPE", "CSV")).upper()
            if var_type == "CSV":
                file_format = handle_csv(options)
            elif var_type == "PARQUET":
                file_format = ReadParquet()
            elif var_type == "JSON":
                file_format = ReadJSON()
            else:
                raise NotImplementedError(f"{var_type} FILE_FORMAT")
        elif var == "FORCE":
            force = True
        elif var == "FILES":
            files = [lit.name for lit in param.find_all(exp.Literal)]
        elif var == "PURGE":
            purge = True
        elif var == "ON_ERROR":
            if isinstance(param.expression, (exp.Var, exp.Literal)):
                on_error = param.expression.name.upper()
            elif isinstance(param.expression, exp.Placeholder):
                on_error = pop_qmark_param(params, expr, param.expression)
            else:
                raise NotImplementedError(f"{param.expression.__class__=}")

            if not (isinstance(on_error, str) and on_error.upper() == "ABORT_STATEMENT"):
                raise NotImplementedError(param)
        elif var == "MATCH_BY_COLUMN_NAME":
            if isinstance(param.expression, exp.Var):
                value = param.expression.name.upper()
                try:
                    match_by_column_name = MatchByColumnName(value)
                except ValueError:
                    raise snowflake.connector.errors.ProgrammingError(
                        msg=f"SQL compilation error:\nInvalid value '{value}' for parameter MATCH_BY_COLUMN_NAME",
                        errno=1008,
                        sqlstate="22023",
                    ) from None
            else:
                raise NotImplementedError(f"MATCH_BY_COLUMN_NAME with {param.expression.__class__=}")
        else:
            raise ValueError(f"Unknown copy parameter: {param.this}")

    return CopyParams(
        files=files,
        file_format=file_format or ReadCSV(),
        force=force,
        purge=purge,
        on_error=on_error,
        match_by_column_name=match_by_column_name,
    )


def _from_source(expr: exp.Copy) -> str:
    # NB: sqlglot parses the from clause as "files" strangely
    from_ = expr.args["files"][0].this

    if isinstance(from_, exp.Select):
        from_table = from_.args.get("from_")
        # if a subquery is used in the FROM clause it must be loaded from a stage not an external location
        assert isinstance(from_table, exp.From), f"{from_table.__class__} is not a From"
        assert isinstance(from_table.this, exp.Table), f"{from_table.__class__} is not a Table"
        var = from_table.this.this
        if not isinstance(var, exp.Var):
            # not a very helpful message, but this is what Snowflake returns
            raise snowflake.connector.errors.ProgrammingError(
                msg=f"SQL compilation error:\ninvalid URL prefix found in: {from_table.this.this}",
                errno=1011,
                sqlstate="42601",
            )
        # return the name of the stage, eg: @stage1
        return var.this
    elif isinstance(from_, exp.Var):
        # return the name of the stage, eg: @stage1
        return from_.this

    assert isinstance(from_, exp.Literal), f"{from_} is not a exp.Literal"
    # return url
    return from_.name


def stage_url_from_var(
    var: str,
    duck_conn: DuckDBPyConnection,
    current_database: str | None,
    current_schema: str | None,
    table_stages: stage.TableStages,
    target: ResolvedTable,
    storage: StageStorage,
) -> str:
    # a stage reference can include a path suffix, eg: @stage1/dir/file.csv.gz
    stage_var, _, path = var.partition("/")
    database_name, schema_name, name = stage.parts_from_var(stage_var, current_database, current_schema)
    fqname = f"{database_name}.{schema_name}.{name}"

    if is_table_stage(name):
        url = storage.internal_dir(table_stages.resolve_for_copy(database_name, schema_name, name, target.logical_name))
    else:
        rows = duck_conn.execute(
            """
            SELECT url FROM _fs_global._fs_information_schema._fs_stages
            WHERE database_name = ? and schema_name  = ? and name = ?
            """,
            (database_name, schema_name, name),
        ).fetchall()
        if not rows:
            raise stage.not_found_error(fqname)
        # if no URL is found, it is an internal stage ie: local directory
        url = rows[0][0] or storage.internal_dir(fqname)

    return f"{url.rstrip('/')}/{path}" if path else url


def _source_urls(source: str, files: list[str]) -> list[str]:
    """Convert from_source to a list of URLs."""
    scheme, netloc, path, params, query, fragment = urlparse(source)
    if not scheme:
        raise snowflake.connector.errors.ProgrammingError(
            msg=f"SQL compilation error:\ninvalid URL prefix found in: '{source}'", errno=1011, sqlstate="42601"
        )

    # rebuild url from components to ensure correct handling of host slash
    return [_urlunparse(scheme, netloc, path, params, query, fragment, file) for file in files] or [source]


def _source_glob(source: str, duck_conn: DuckDBPyConnection, storage: StageStorage) -> list[str]:
    """List files from the source using duckdb glob."""
    if storage.is_internal(source):
        sql = storage.internal_files_sql(source)
    else:
        scheme, _netloc, _path, _params, _query, _fragment = urlparse(source)
        glob = f"{source}/*" if scheme == "file" else f"{source}*"
        sql = f"SELECT file FROM glob('{glob}')"
    backend.log_sql(sql)
    result = duck_conn.execute(sql).fetchall()
    return [r[0] for r in result]


def _urlunparse(scheme: str, netloc: str, path: str, params: str, query: str, fragment: str, suffix: str) -> str:
    """Construct a URL from its components appending suffix to the last used component."""
    if fragment:
        fragment += suffix
    elif query:
        query += suffix
    elif params:
        params += suffix
    else:
        path += suffix
    return urlunparse((scheme, netloc, path, params, query, fragment))


def _inserts(
    expr: exp.Copy,
    params: CopyParams,
    urls: list[str],
    storage: StageStorage,
    parquet_info: ParquetLoadInfo | None = None,
) -> list[Expr]:
    """Generate INSERT statements for COPY INTO."""
    # INTO expression
    target = expr.this

    from_ = expr.args["files"][0]
    if isinstance(from_, exp.Subquery):
        select = from_.this
        assert isinstance(select, exp.Select), f"{select.__class__} is not a Select"
        columns = _strip_json_extract(select).expressions
        # Subquery already specifies columns explicitly, don't use BY NAME
        return [
            exp.Insert(
                this=target,
                expression=exp.Select(expressions=columns).from_(
                    exp.Table(this=params.file_format.read_expression(url, is_internal=storage.is_internal(url)))
                ),
                by_name=False,
            )
            for url in urls
        ]

    if parquet_info and parquet_info.is_single_variant:
        # Single VARIANT column: convert entire parquet row to JSON
        inserts = []
        for url in urls:
            parquet_col_names = parquet_info.parquet_columns[url]

            # Build json_object call: json_object('col1', col1, 'col2', col2, ...)
            json_args: list[Expr] = []
            for col in parquet_col_names:
                json_args.append(exp.Literal.string(col))
                json_args.append(exp.Column(this=exp.Identifier(this=col, quoted=True)))

            select_expr = exp.Anonymous(this="json_object", expressions=json_args)

            inserts.append(
                exp.Insert(
                    this=target,
                    expression=exp.Select(expressions=[select_expr]).from_(
                        exp.Table(this=params.file_format.read_expression(url, is_internal=storage.is_internal(url)))
                    ),
                    by_name=False,
                )
            )
        return inserts

    if parquet_info and parquet_info.target_columns:
        # MATCH_BY_COLUMN_NAME: match parquet columns to table columns
        target_columns = parquet_info.target_columns
        inserts = []
        for url in urls:
            matched_columns = _match_parquet_columns(
                parquet_info.parquet_columns[url], target_columns, params.match_by_column_name
            )
            # Create SELECT with matched columns (matching cols) and NULLs (unmatched table cols)
            select_exprs: list[Expr] = []
            for target_col in target_columns:
                if target_col in matched_columns:
                    parquet_col = matched_columns[target_col]
                    select_exprs.append(
                        exp.Alias(
                            this=exp.Column(this=exp.Identifier(this=parquet_col, quoted=True)),
                            alias=exp.Identifier(this=encode_ident(target_col), quoted=True),
                        )
                    )
                else:
                    select_exprs.append(
                        exp.Alias(
                            this=exp.Null(),
                            alias=exp.Identifier(this=encode_ident(target_col), quoted=True),
                        )
                    )

            inserts.append(
                exp.Insert(
                    this=target,
                    expression=exp.Select(expressions=select_exprs).from_(
                        exp.Table(this=params.file_format.read_expression(url, is_internal=storage.is_internal(url)))
                    ),
                    by_name=True,
                )
            )
        return inserts

    # Default: no MATCH_BY_COLUMN_NAME
    columns = [exp.Column(this=exp.Identifier(this=f"column{i}")) for i in range(len(target.expressions))] or [
        exp.Column(this=exp.Star())
    ]
    return [
        exp.Insert(
            this=target,
            expression=exp.Select(expressions=columns).from_(
                exp.Table(this=params.file_format.read_expression(url, is_internal=storage.is_internal(url)))
            ),
            by_name=False,
        )
        for url in urls
    ]


def _get_parquet_column_names(url: str, duck_conn: DuckDBPyConnection, storage: StageStorage) -> list[str]:
    """Get column names from a parquet file."""
    read = ReadParquet().read_expression(url, is_internal=storage.is_internal(url)).sql(dialect="duckdb")
    result = duck_conn.execute(f"DESCRIBE SELECT * FROM {read}").fetchall()
    return [r[0] for r in result]


class MatchByColumnName(Enum):
    NONE = "NONE"
    CASE_SENSITIVE = "CASE_SENSITIVE"
    CASE_INSENSITIVE = "CASE_INSENSITIVE"


@dataclass
class ParquetLoadInfo:
    """Pre-resolved column info for non-subquery parquet loads."""

    parquet_columns: dict[str, list[str]]  # url -> column names
    target_columns: list[str] | None = None  # set when MATCH_BY_COLUMN_NAME is active
    is_single_variant: bool = False  # set when dest is a single VARIANT column


def _match_parquet_columns(
    parquet_col_names: list[str],
    target_columns: list[str],
    match_mode: MatchByColumnName,
) -> dict[str, str]:
    """Match parquet columns to target table columns.

    Returns:
        Dict mapping target column name (uppercase) to parquet column name.
        Empty dict if match_mode is NONE.
    """
    if match_mode == MatchByColumnName.NONE:
        return {}
    if match_mode == MatchByColumnName.CASE_SENSITIVE:
        return {col: col for col in target_columns if col in parquet_col_names}
    # CASE_INSENSITIVE
    parquet_lookup = {name.upper(): name for name in parquet_col_names}
    return {tc: parquet_lookup[tc] for tc in target_columns if tc in parquet_lookup}


def _strip_json_extract(expr: exp.Select) -> exp.Select:
    """
    Strip $1 prefix from SELECT statement columns.
    """
    dollar1 = exp.Parameter(this=exp.Literal(this="1", is_string=False))

    for p in expr.find_all(exp.Parameter):
        if p == dollar1 and p.parent and (key := p.parent.expression.find(exp.JSONPathKey)):
            assert p.parent.parent, expr
            p.parent.parent.args["this"] = exp.to_identifier(key.this)

    return expr


def handle_csv(options: dict[str, Any]) -> ReadCSV:
    """Translate Snowflake FILE_FORMAT options into DuckDB read_csv settings."""
    skip_header = ReadCSV.skip_header
    quote = ReadCSV.quote
    sep = ReadCSV.sep
    null_if = ["\\N"]  # Snowflake's default NULL_IF; explicit NULL_IF replaces it.
    compression = ReadCSV.compression
    empty_field_as_null = True

    for name, value in options.items():
        if name == "TYPE":
            continue

        elif name == "SKIP_HEADER":
            skip_header = int(value)
        elif name == "FIELD_OPTIONALLY_ENCLOSED_BY":
            quote = "" if str(value).upper() == "NONE" else str(value)
        elif name == "FIELD_DELIMITER":
            sep = str(value)
        elif name == "NULL_IF":
            null_if = [str(v) for v in value] if isinstance(value, list) else [str(value)]
        elif name == "EMPTY_FIELD_AS_NULL":
            empty_field_as_null = bool(value)
        elif name == "ESCAPE_UNENCLOSED_FIELD":
            # duckdb does not support escaping in unenclosed fields, which matches ESCAPE_UNENCLOSED_FIELD = NONE
            # The Snowflake default is \ which is not supported by DuckDB. So fakesnow behaviour differs.
            if str(value).upper() != "NONE":
                raise NotImplementedError(f"ESCAPE_UNENCLOSED_FIELD = {value}")
        elif name == "COMPRESSION":
            comp = str(value).upper()
            if comp in {"GZIP", "NONE"}:
                compression = comp.lower()
            elif comp not in {"AUTO", "AUTO_DETECT"}:
                # AUTO matches duckdb's default of detecting compression from the file extension
                raise NotImplementedError(f"COMPRESSION = {value}")
        else:
            raise NotImplementedError(f"FILE_FORMAT option {name}")

    # DuckDB's nullstr replaces its empty-field marker; preserve it when Snowflake
    # treats empty fields as null, alongside the default or explicit NULL_IF values.
    if empty_field_as_null:
        if "" not in null_if:
            null_if = ["", *null_if]
    elif "" in null_if:
        raise NotImplementedError("EMPTY_FIELD_AS_NULL = FALSE with NULL_IF containing ''")

    return ReadCSV(
        skip_header=skip_header,
        quote=quote,
        sep=sep,
        null_if=null_if,
        compression=compression,
    )


class FileTypeHandler(Protocol):
    def read_expression(self, url: str, *, is_internal: bool = False) -> Expr: ...

    @staticmethod
    def file_literal(url: str, *, is_internal: bool = False) -> exp.Literal:
        return exp.Literal.string(glob_escape(url) if is_internal else url)

    @staticmethod
    def make_eq(name: str, value: list | str | int | bool) -> exp.EQ:
        if isinstance(value, list):
            expression = exp.array(*[exp.Literal(this=str(v), is_string=isinstance(v, str)) for v in value])
        elif isinstance(value, bool):
            expression = exp.Boolean(this=value)
        else:
            expression = exp.Literal(this=str(value), is_string=isinstance(value, str))

        return exp.EQ(this=exp.Literal(this=name, is_string=False), expression=expression)


@dataclass
class ReadCSV(FileTypeHandler):
    """DuckDB read_csv settings.

    Defaults match equivalent Snowflake's CSV defaults.
    """

    skip_header: int = 0
    quote: str | None = ""  # Snowflake disables CSV quoting by default.
    sep: str = ","
    null_if: list[str] | None = field(
        default_factory=lambda: ["", "\\N"]  # combines Snowflake's defaults of EMPTY_FIELD_AS_NULL=TRUE + NULL_IF='\N'
    )
    compression: str | None = None  # when unspecified, DuckDB auto-detects based on file extension

    def read_expression(self, url: str, *, is_internal: bool = False) -> Expr:
        # don't parse header and use as column names, keep them as column0, column1, etc
        args = [self.make_eq("header", False)]

        if self.skip_header:
            args.append(self.make_eq("skip", self.skip_header))

        if self.quote is not None:
            quote = self.quote.replace("'", "''")
            args.append(self.make_eq("quote", quote))

        if self.sep and self.sep != ",":
            delimiter = self.sep.replace("'", "''")
            args.append(self.make_eq("sep", delimiter))

        if self.null_if is not None:
            args.append(self.make_eq("nullstr", [v.replace("'", "''") for v in self.null_if]))

        if self.compression:
            args.append(self.make_eq("compression", self.compression))

        return exp.func("read_csv", self.file_literal(url, is_internal=is_internal), *args)


@dataclass
class ReadParquet(FileTypeHandler):
    def read_expression(self, url: str, *, is_internal: bool = False) -> Expr:
        return exp.func("read_parquet", self.file_literal(url, is_internal=is_internal))


@dataclass
class ReadJSON(FileTypeHandler):
    def read_expression(self, url: str, *, is_internal: bool = False) -> Expr:
        # Snowflake loads each newline delimited JSON value as a row in a single VARIANT column
        return exp.func("read_json_objects", exp.Literal(this=url, is_string=True))


@dataclass
class CopyParams:
    files: list[str] = field(default_factory=list)
    # Snowflake defaults to CSV when no file format is specified
    file_format: FileTypeHandler = field(default_factory=ReadCSV)
    force: bool = False
    purge: bool = False
    on_error: str = "ABORT_STATEMENT"  # Default to ABORT_STATEMENT
    match_by_column_name: MatchByColumnName = MatchByColumnName.NONE
