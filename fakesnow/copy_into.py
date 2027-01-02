from __future__ import annotations

import datetime
from dataclasses import dataclass, field, replace
from enum import Enum
from glob import escape as glob_escape
from typing import TYPE_CHECKING, Any, Protocol, cast
from urllib.parse import urlparse, urlunparse

import duckdb
import snowflake.connector.errors
from duckdb import DuckDBPyConnection
from sqlglot import Expr, exp

import fakesnow.backend as backend
from fakesnow.backend import ident_logical, raw_identifier
from fakesnow.catalog import CSV_DEFAULT_OPTIONS, LoadHistoryRecord
from fakesnow.dialect import FakesnowDuckDB, parse_options
from fakesnow.params import ParamBinder, Params
from fakesnow.storage import StageStorage
from fakesnow.types import Column, QueryResult, SnowflakeType, StatementType

if TYPE_CHECKING:
    from fakesnow.catalog import Catalog, ResolvedTable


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
    catalog: Catalog,
    target: ResolvedTable,
    storage: StageStorage,
    params: Params = None,
) -> QueryResult:
    binder = ParamBinder(expr, params)
    cparams = _params(expr, binder, catalog=catalog, current_database=current_database, current_schema=current_schema)
    remaining_params = binder.remaining()

    from_source = _from_source(expr)
    if from_source.startswith("@"):
        stage_root, subpath = catalog.resolve_stage_url_for_copy(
            from_source[1:], current_database, current_schema, target, storage
        )
        source = f"{stage_root.rstrip('/')}/{subpath}" if subpath else stage_root
    else:
        stage_root, subpath = from_source, ""
        source = from_source
    if cparams.files:
        urls = (
            [storage.resolve_internal_path(stage_root, subpath, file) for file in cparams.files]
            if storage.is_internal(stage_root)
            else _source_urls(source, cparams.files)
        )
    else:
        urls = _source_glob(source, duck_conn, storage)
    if not cparams.files and not cparams.force:
        # Without an explicit FILES=(...) list, Snowflake silently omits already-loaded files
        # and reports 0 files processed if none remain.
        urls = [url for url in urls if not catalog.has_loaded_file(target, storage.load_history_key(url))]
    if not urls:
        return QueryResult.status("Copy executed with 0 files processed.", statement_type=StatementType.COPY)

    entries = [
        (
            url,
            key := storage.load_history_key(url),
            bool(cparams.files) and not cparams.force and catalog.has_loaded_file(target, key),
        )
        for url in urls
    ]
    urls_to_load = [url for url, _, skip in entries if not skip]

    is_subquery = isinstance(expr.args["files"][0], exp.Subquery)
    if is_subquery and isinstance(cparams.file_format, ReadCSV):
        cparams = replace(cparams, file_format=replace(cparams.file_format, all_varchar=True))

    parquet_info = None
    if isinstance(cparams.file_format, ReadParquet) and not is_subquery:
        columns = catalog.table_columns(target)
        if cparams.match_by_column_name != MatchByColumnName.NONE:
            target_cols: list[str] | None = [col[0] for col in columns]
        else:
            # Parquet without MATCH_BY_COLUMN_NAME or subquery requires a single VARIANT column
            if not (len(columns) == 1 and columns[0][1] == "JSON"):
                raise snowflake.connector.errors.ProgrammingError(
                    msg="SQL compilation error:\nPARQUET file format can produce one and only one column of type variant, object, or array. Load data into separate columns using the MATCH_BY_COLUMN_NAME copy option or copy with transformation.",  # noqa: E501
                    errno=2019,
                    sqlstate="0A000",
                )
            target_cols = None
        parquet_columns = {url: _get_parquet_column_names(url, duck_conn, storage) for url in urls_to_load}
        parquet_info = ParquetLoadInfo(parquet_columns, target_columns=target_cols)

    inserts_to_load = _inserts(expr, cparams, urls_to_load, storage, parquet_info)
    if inserts_to_load:
        catalog.enforce_dml_scale(inserts_to_load, target)
    insert_iter = iter(inserts_to_load)

    histories: list[LoadHistoryRecord] = []
    load_time = datetime.datetime.now(datetime.UTC).isoformat()
    try:
        for url, history_key, skip in entries:
            if skip:
                affected_count = 0
                status = "LOAD_SKIPPED"
                error_limit = None
                error_count = 1
                first_error_message = "File was loaded before."
            else:
                sql = next(insert_iter).sql(dialect=FakesnowDuckDB)
                backend.log_sql(sql, remaining_params)
                duck_conn.execute(sql, remaining_params)
                (affected_count,) = duck_conn.fetchall()[0]
                status = "LOADED"
                error_limit = 1
                error_count = 0
                first_error_message = None
                path = storage.file_path(url)
                if cparams.purge:
                    storage.remove_file(path)

            history = LoadHistoryRecord(
                schema_name=target.schema,
                file_name=history_key,
                table_name=target.table,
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
                _result_file_name(url, storage),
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
            for h, url in zip(histories, urls, strict=True)
        ]
        return QueryResult.from_rows(
            _COPY_RESULT_COLUMNS,
            rows,
            statement_type=StatementType.COPY,
        )
    except duckdb.IOException as e:
        if isinstance(e, duckdb.HTTPException) or "No files found" in str(e):
            raise snowflake.connector.errors.ProgrammingError(msg=e.args[0], errno=91016, sqlstate="22000") from None
        raise
    except duckdb.ConversionException as e:
        raise snowflake.connector.errors.ProgrammingError(msg=e.args[0], errno=100038, sqlstate="22018") from None


def _result_file_name(url: str, storage: StageStorage) -> str:
    path = storage.file_path(url)
    return storage.internal_file_name(path) if storage.is_internal(path) else url


def file_format_options(
    param: exp.CopyParameter,
    catalog: Catalog | None,
    current_database: str | None,
    current_schema: str | None,
) -> dict[str, Any]:
    options = parse_options(param.expressions)
    if format_name := options.pop("FORMAT_NAME", None):
        # Other options in the same FILE_FORMAT clause override the named format's settings.
        assert catalog is not None, "catalog is required to resolve FORMAT_NAME"
        options = {**catalog.lookup_file_format(str(format_name), current_database, current_schema), **options}
    return options


def _params(
    expr: exp.Copy,
    binder: ParamBinder,
    catalog: Catalog | None = None,
    current_database: str | None = None,
    current_schema: str | None = None,
) -> CopyParams:
    files: list[str] = []
    file_format: FileTypeHandler | None = None
    force = False
    purge = False
    on_error = "ABORT_STATEMENT"
    match_by_column_name = MatchByColumnName.NONE

    for param in cast(list[exp.CopyParameter], expr.args.get("params", [])):
        assert isinstance(param.this, exp.Var), f"{param.this.__class__} is not a Var"
        var = param.this.name.upper()
        if var == "FILE_FORMAT":
            if file_format:
                raise ValueError("Duplicate FILE_FORMAT parameter")

            options = file_format_options(param, catalog, current_database, current_schema)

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
            force = bool_option(param.expression, "FORCE", binder)
        elif var == "FILES":
            files = [lit.name for lit in param.find_all(exp.Literal)]
        elif var == "PURGE":
            purge = bool_option(param.expression, "PURGE", binder)
        elif var == "ON_ERROR":
            if isinstance(param.expression, (exp.Var, exp.Literal)):
                on_error = param.expression.name.upper()
            elif isinstance(param.expression, exp.Placeholder):
                on_error = binder.consume(param.expression)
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


def bool_option(expr: Expr | None, name: str, binder: ParamBinder) -> bool:
    if isinstance(expr, exp.Boolean):
        return bool(expr.this)
    if isinstance(expr, exp.Placeholder):
        val = binder.consume(expr)
        if isinstance(val, bool):
            return val
        param_type = "fixed" if isinstance(val, int) else "real" if isinstance(val, float) else "text"
        raise snowflake.connector.errors.ProgrammingError(
            msg=(
                f"SQL compilation error:\nCan not convert parameter '{expr.name}' "
                f"of type [{param_type}] into expected type [boolean]"
            ),
            errno=1038,
            sqlstate="22023",
        )
    raw = expr.sql(dialect="snowflake") if expr is not None else None
    raise snowflake.connector.errors.ProgrammingError(
        msg=f"SQL compilation error:\ninvalid value [{raw}] for parameter '{name}'",
        errno=1008,
        sqlstate="22023",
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
        # the stage can also be quoted as a string, eg: '@"stage1"', which write_pandas does
        if isinstance(var, exp.Literal) and var.is_string and var.name.startswith("@"):
            return var.name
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
) -> list[exp.Insert]:
    """Generate INSERT statements for COPY INTO."""
    target = expr.this
    from_ = expr.args["files"][0]

    subquery_exprs: list[Expr] | None = None
    if isinstance(from_, exp.Subquery):
        select = from_.this
        assert isinstance(select, exp.Select), f"{select.__class__} is not a Select"
        alias_node = select.args["from_"].this.args.get("alias")
        stage_alias = ident_logical(alias_node.this) if isinstance(alias_node, exp.TableAlias) else None
        subquery_exprs = _strip_json_extract(select, params.file_format, stage_alias).expressions

    def _select_exprs(url: str) -> list[Expr]:
        if subquery_exprs is not None:
            return subquery_exprs

        if parquet_info is not None:
            parquet_cols = parquet_info.parquet_columns[url]
            if parquet_info.target_columns:
                if params.match_by_column_name == MatchByColumnName.CASE_SENSITIVE:
                    matched = {c: c for c in parquet_info.target_columns if c in parquet_cols}
                else:
                    lookup = {c.upper(): c for c in parquet_cols}
                    matched = {tc: lookup[tc] for tc in parquet_info.target_columns if tc in lookup}
                return [
                    exp.Alias(
                        this=(
                            exp.Column(this=raw_identifier(matched[tc], quoted=True)) if tc in matched else exp.Null()
                        ),
                        alias=exp.Identifier(this=tc, quoted=True),
                    )
                    for tc in parquet_info.target_columns
                ]
            # Single VARIANT column: convert entire parquet row to JSON
            json_args: list[Expr] = [
                arg
                for col in parquet_cols
                for arg in (exp.Literal.string(col), exp.Column(this=raw_identifier(col, quoted=True)))
            ]
            return [exp.Anonymous(this="json_object", expressions=json_args)]

        return [exp.Var(this=f"#{i + 1}") for i in range(len(target.expressions))] or [exp.Column(this=exp.Star())]

    return [
        exp.Insert(
            this=target,
            expression=exp.Select(expressions=_select_exprs(url)).from_(
                exp.Table(this=params.file_format.read_expression(url, is_internal=storage.is_internal(url)))
            ),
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
    """Pre-resolved column info for non-subquery parquet loads (target_columns=None means single VARIANT)."""

    parquet_columns: dict[str, list[str]]  # url -> column names
    target_columns: list[str] | None = None  # set when MATCH_BY_COLUMN_NAME is active


def _strip_json_extract(expr: exp.Select, file_format: FileTypeHandler, stage_alias: str | None = None) -> exp.Select:
    """Rewrite stage column references ($1, $2, ...) for DuckDB file readers."""
    for p in list(expr.find_all(exp.Parameter)):
        if not (isinstance(p.this, exp.Literal) and p.this.is_int):
            continue
        pos = int(p.this.this)
        if pos < 1:
            continue
        owner = p
        if isinstance(p.parent, exp.Column) and p.parent.table:
            if stage_alias is None or ident_logical(p.parent.args.get("table")) != stage_alias:
                continue
            owner = p.parent
        if (
            pos == 1
            and isinstance(owner.parent, (exp.JSONExtract, exp.JSONExtractScalar))
            and owner.arg_key == "this"
            and owner.parent.expression is not None
            and (key := owner.parent.expression.find(exp.JSONPathKey))
        ):
            owner.parent.replace(raw_identifier(key.this))
        elif isinstance(file_format, ReadCSV):
            owner.replace(exp.Var(this=f"#{pos}"))

    return expr


def handle_csv(options: dict[str, Any]) -> ReadCSV:
    """Translate Snowflake FILE_FORMAT options into DuckDB read_csv settings."""
    merged = {**CSV_DEFAULT_OPTIONS, **options}
    skip_header = 0
    quote: str | None = ""
    sep = ","
    null_if: list[str] = []
    compression: str | None = None
    empty_field_as_null = True

    for name, value in merged.items():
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
    all_varchar: bool = False

    def read_expression(self, url: str, *, is_internal: bool = False) -> Expr:
        # don't parse header and use as column names, keep them as column0, column1, etc
        args = [self.make_eq("header", False)]

        if self.skip_header:
            args.append(self.make_eq("skip", self.skip_header))

        if self.quote is not None:
            args.append(self.make_eq("quote", self.quote))

        if self.sep:
            args.append(self.make_eq("sep", self.sep))

        if self.null_if is not None:
            args.append(self.make_eq("nullstr", self.null_if))

        if self.compression:
            args.append(self.make_eq("compression", self.compression))

        if self.all_varchar:
            args.append(self.make_eq("all_varchar", True))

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
