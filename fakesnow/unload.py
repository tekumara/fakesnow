"""COPY INTO an internal stage with Parquet output."""

from __future__ import annotations

import re
from string import ascii_lowercase, ascii_uppercase
from typing import TYPE_CHECKING, cast

import snowflake.connector.errors
from sqlglot import exp

from fakesnow.backend import decode_ident, translate_errors
from fakesnow.copy_into import bool_option, file_format_options
from fakesnow.dialect import FakesnowDuckDB
from fakesnow.lowering import lower_ast
from fakesnow.params import ParamBinder, Params
from fakesnow.types import Column, QueryResult, SnowflakeType, StatementType

if TYPE_CHECKING:
    from duckdb import DuckDBPyConnection

    from fakesnow.catalog import Catalog
    from fakesnow.planner import SqlStep
    from fakesnow.storage import StageStorage


_ASCII_LOWER = str.maketrans(ascii_uppercase, ascii_lowercase)


def unload_destination(expression: exp.Copy) -> str | None:
    target = expression.this
    if isinstance(target, exp.Table):
        location = target.this
        if isinstance(location, exp.Var) and location.name.startswith("@"):
            return location.name
        if isinstance(location, exp.Literal) and location.is_string:
            if location.name.startswith("@"):
                return location.name
            if scheme := re.match(r"([a-zA-Z][a-zA-Z0-9+.-]*):", location.name):
                raise NotImplementedError(f"COPY INTO location with URL scheme {scheme[1]}")
    return None


def unload_query(expression: exp.Copy) -> exp.Query:
    sources = expression.args.get("files") or []
    if len(sources) == 1:
        source = sources[0]
        if isinstance(source, exp.Table):
            return exp.select(exp.Star()).from_(source)
        if isinstance(source, exp.Subquery) and isinstance(source.this, exp.Query):
            return source.this
    raise NotImplementedError("COPY INTO location requires a table or query")


def unload(
    conn: DuckDBPyConnection,
    catalog: Catalog,
    storage: StageStorage,
    database: str | None,
    schema: str | None,
    expression: exp.Copy,
    destination: str,
    params: Params,
    step: SqlStep,
) -> QueryResult:
    try:
        stage_root, path = catalog.resolve_stage_url_for_copy(destination[1:], database, schema, None, storage)
    except (ValueError, snowflake.connector.errors.OperationalError) as error:
        raise snowflake.connector.errors.ProgrammingError(msg=f"Invalid unload destination: {destination}") from error

    if (credentials := expression.args.get("credentials")) and credentials.args:
        names = ("STORAGE_INTEGRATION" if key == "storage" else key.upper() for key in credentials.args)
        raise NotImplementedError(f"COPY INTO location with {', '.join(names)}")

    binder = ParamBinder(expression, params)
    flags = dict.fromkeys(("HEADER", "OVERWRITE", "SINGLE"), False)
    seen = set()
    file_format = {}
    for option in cast(list[exp.CopyParameter], expression.args.get("params") or []):
        name = option.this.name.upper()
        if name in seen:
            raise snowflake.connector.errors.ProgrammingError(msg=f"Duplicate COPY INTO option: {name}")
        seen.add(name)
        if name == "FILE_FORMAT":
            if option.expression is not None:
                raise NotImplementedError("COPY INTO location with FILE_FORMAT outside parentheses")
            try:
                file_format = file_format_options(option, catalog, database, schema)
            except (AssertionError, ValueError) as error:
                raise snowflake.connector.errors.ProgrammingError(msg=f"Invalid unload FILE_FORMAT: {error}") from error
        elif name in flags:
            flags[name] = bool_option(option.expression, name, binder)
        else:
            raise NotImplementedError(f"COPY INTO location with {name}")

    format_type = str(file_format.pop("TYPE", "CSV")).upper()
    if format_type != "PARQUET":
        raise NotImplementedError(f"COPY INTO location with {format_type} FILE_FORMAT")
    compression = str(file_format.pop("COMPRESSION", "AUTO")).upper()
    if compression not in ("AUTO", "SNAPPY", "NONE"):
        raise NotImplementedError(f"Parquet unload with COMPRESSION={compression}")
    if file_format:
        raise NotImplementedError(f"Parquet unload with FILE_FORMAT options {', '.join(file_format)}")

    filename = f"{path}data" if not path or path.endswith("/") else path
    suffix = ""
    if not flags["SINGLE"]:
        separator = "" if filename.endswith("_") else "_"
        extension = ".parquet" if compression == "NONE" else ".snappy.parquet"
        suffix = f"{separator}0_0_0{extension}"

    target = storage.unload_path(stage_root, filename, suffix, destination)
    remaining = binder.remaining()
    query = lower_ast(step.expression, current_database=database, current_schema=schema)
    bound = catalog.prepare(query, database, schema, remaining)
    sql = bound.expression.sql(dialect=FakesnowDuckDB)
    query_params = remaining if bound.expression.find(exp.Placeholder) else None

    with translate_errors(transformed=bound.expression):
        columns = conn.execute(f"DESCRIBE {sql}", query_params).fetchall()
        if any(dtype == "TIMESTAMP WITH TIME ZONE" for _, dtype, *_ in columns):
            raise snowflake.connector.errors.ProgrammingError(
                msg="Parquet unload does not support TIMESTAMP_TZ or TIMESTAMP_LTZ result columns."
            )
        # Rename by position so duplicate source column names can be unloaded.
        aliases = [f"_COL_{i}" for i in range(len(columns))]
        names = [decode_ident(col[0]) for col in columns] if flags["HEADER"] else aliases
        # DuckDB compares identifiers case-insensitively for ASCII letters only.
        if len({name.translate(_ASCII_LOWER) for name in names}) != len(names):
            raise NotImplementedError("Parquet unload with HEADER=TRUE and duplicate column names")
        projections = []
        for alias, name, (_, dtype, *_) in zip(aliases, names, columns, strict=True):
            value = alias
            if dtype in ("HUGEINT", "UHUGEINT"):
                value = f"CAST({alias} AS DECIMAL(38,0))"
            elif dtype == "JSON" or dtype.endswith("]") or dtype.startswith(("STRUCT(", "MAP(")):
                value = f"CAST(TO_JSON({alias}) AS VARCHAR)"
            quoted = exp.to_identifier(name, quoted=True).sql(dialect="duckdb")
            projections.append(f"{value} AS {quoted}")
        query_sql = f"SELECT {', '.join(projections)} FROM ({sql}) AS unload_source({', '.join(aliases)})"
        codec = "uncompressed" if compression == "NONE" else "snappy"
        count = size = 0
        with storage.unload_temp_file() as temp_file:
            quoted = exp.Literal.string(temp_file).sql(dialect="duckdb")
            copy_sql = (
                f"COPY ({query_sql}) TO {quoted} "
                f"(FORMAT PARQUET, COMPRESSION '{codec}', WRITE_EMPTY_FILE FALSE, RETURN_STATS TRUE)"
            )
            if stats := conn.execute(step.seeded_sql(copy_sql), query_params).fetchone():
                storage.publish_file(temp_file, target, destination, overwrite=flags["OVERWRITE"])
                count, size = int(stats[1]), int(stats[2])

    # DuckDB provides the Parquet file size, which we report for both byte counts.
    return QueryResult.from_rows(
        tuple(Column(name, SnowflakeType.fixed()) for name in ("rows_unloaded", "input_bytes", "output_bytes")),
        [(count, size, size)],
        statement_type=StatementType.COPY,
    )
