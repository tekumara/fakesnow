"""Snowflake SQL parser and Fakesnow's DuckDB code-generation backend.

Boundary with ``fakesnow.lowering``:
- Default here (``FakesnowDuckDB.Generator``) for stateless, local 1-to-1
  Snowflake -> DuckDB translations (types, leaf functions, syntax/precedence
  tweaks, identifier PUA encoding) whose output is not inspected by later AST
  passes or catalog binding, and whose source AST node type is not synthesized
  internally by ``DuckDB.Generator`` as a DuckDB target primitive.
- Put transforms in ``fakesnow.lowering`` when a later AST pass, the planner,
  or ``Catalog.prepare()`` needs to see the rewritten AST, when the transform
  needs session context (e.g. ``current_schema``), when it restructures/expands
  statements, or when ``DuckDB.Generator`` synthesizes the same AST node type
  internally (e.g. ``exp.Array``/LIST builders, ``exp.Cast(..., TIMESTAMP)``,
  ``exp.DateTrunc``) so only Snowflake-source nodes are rewritten.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable
from typing import Any, ClassVar

import snowflake.connector.errors
import sqlglot
from sqlglot import Expr, TokenType, exp
from sqlglot.dialects.duckdb import DuckDB
from sqlglot.dialects.snowflake import Snowflake
from sqlglot.errors import ParseError
from sqlglot.optimizer.scope import Scope

from fakesnow.backend import encode_ident, ident_logical, sql_decode
from fakesnow.temporal import (
    TIMESTAMP_WITH_OFFSET_TYPES,
    TS_FLOOR_TYPES,
    dateadd_sql,
    datediff_sql,
    datetrunc_sql,
    floor_spec_for_dtype,
    floor_sql,
    is_text_cast,
    timefromparts_sql,
)
from fakesnow.types import SERVER_VERSION, StatementType

_STATEMENT_TYPES: dict[type[Expr], StatementType] = {
    exp.Select: StatementType.SELECT,
    exp.Insert: StatementType.INSERT,
    exp.MultitableInserts: StatementType.MULTI_INSERT,
    exp.Update: StatementType.UPDATE,
    exp.Delete: StatementType.DELETE,
    exp.Merge: StatementType.MERGE,
    exp.Copy: StatementType.COPY,
    exp.Show: StatementType.SHOW,
    exp.Describe: StatementType.DESCRIBE,
    exp.Create: StatementType.DDL,
    exp.Drop: StatementType.DDL,
    exp.Alter: StatementType.DDL,
    exp.TruncateTable: StatementType.DDL,
    exp.Commit: StatementType.TCL,
    exp.Rollback: StatementType.TCL,
    exp.Transaction: StatementType.TCL,
    exp.Use: StatementType.USE,
}


def _dcolon_cast(parser: Snowflake.Parser, this: Expr, to: Expr) -> Expr:
    cast = parser.build_cast(strict=parser.STRICT_CAST, this=this, to=to)
    cast.meta["dcolon"] = True
    return cast


class _SnowflakeCastAsWritten(Snowflake.Generator):
    def cast_sql(self, expression: exp.Cast, safe_prefix: str | None = None) -> str:
        if expression.meta.get("dcolon"):
            return f"{self.sql(expression, 'this')}::{self.sql(expression, 'to')}"
        return super().cast_sql(expression, safe_prefix=safe_prefix)


def cast_projection_name(expression: Expr) -> str:
    """Render an unaliased cast projection name matching Snowflake's written cast spelling."""
    return _SnowflakeCastAsWritten(dialect=Snowflake).sql(expression.copy()).upper()


class _Snowflake(Snowflake):
    class Parser(Snowflake.Parser):
        # DuckDB accepts unquoted ROWS as an identifier/alias, whereas Snowflake reserves it.
        # RESERVED_TOKENS blocks explicit `AS rows` (which otherwise takes _advance_any());
        # removing from the alias/id token sets blocks unquoted `rows` without AS.
        RESERVED_TOKENS: ClassVar[set[TokenType]] = Snowflake.Parser.RESERVED_TOKENS | {TokenType.ROWS}
        ID_VAR_TOKENS: ClassVar[set[TokenType]] = Snowflake.Parser.ID_VAR_TOKENS - {TokenType.ROWS}
        TABLE_ALIAS_TOKENS: ClassVar[set[TokenType]] = Snowflake.Parser.TABLE_ALIAS_TOKENS - {TokenType.ROWS}
        ALIAS_TOKENS: ClassVar[set[TokenType]] = Snowflake.Parser.ALIAS_TOKENS - {TokenType.ROWS}
        # SQLGlot strips the exp.Table wrapper for NON_TABLE_CREATABLES, dropping
        # schema/database qualifiers and bypassing _resolve_dynamic_identifiers on CREATE TAG.
        NON_TABLE_CREATABLES: ClassVar[set[str]] = Snowflake.Parser.NON_TABLE_CREATABLES - {"TAG"}
        COLUMN_OPERATORS: ClassVar[dict[TokenType, Any]] = {
            **Snowflake.Parser.COLUMN_OPERATORS,
            TokenType.DCOLON: _dcolon_cast,
        }

        def _parse_alter_table_rename(self) -> exp.AlterRename | exp.RenameColumn | None:
            # SQLGlot makes TO optional, which Snowflake requires, so record whether it was there.
            to = self._match_text_seq("TO", advance=False)
            rename = super()._parse_alter_table_rename()
            if isinstance(rename, exp.AlterRename) and to:
                rename.meta["to"] = True
            return rename

        def _parse_show_snowflake(self, this: str, terse: bool = False, iceberg: bool = False) -> exp.Show:
            start = self._index
            show = super()._parse_show_snowflake(this, terse=terse, iceberg=iceberg)
            # sqlglot reports scope_kind="TABLE" both for explicit `IN TABLE <x>` and for
            # the bare shorthand `IN <db>`. Re-tag bare `SHOW SCHEMAS IN <db>` as DATABASE
            # so explicit table scopes stay distinguishable and can be rejected.
            if this.upper() == "SCHEMAS" and show.args.get("scope_kind") == "TABLE":
                tokens = self._tokens[start : self._index]
                in_idx = next((i for i, t in enumerate(tokens[:-1]) if t.token_type == TokenType.IN), None)
                if in_idx is not None and tokens[in_idx + 1].token_type != TokenType.TABLE:
                    show.set("scope_kind", "DATABASE")
            return show


# Snowflake rejects these as unquoted names, and so does DuckDB unless sqlglot quotes them.
SNOWFLAKE_RESERVED_NAMES = frozenset(
    {
        "all",
        "any",
        "by",
        "check",
        "column",
        "create",
        "group",
        "ilike",
        "in",
        "is",
        "null",
        "order",
        "qualify",
        "some",
        "table",
        "tablesample",
        "to",
        "unique",
    }
)


_SEMI_STRUCTURED_TYPES = frozenset({exp.DataType.Type.ARRAY, exp.DataType.Type.OBJECT, exp.DataType.Type.VARIANT})
_INTEGER_TYPES = frozenset(
    {exp.DataType.Type.INT, exp.DataType.Type.BIGINT, exp.DataType.Type.SMALLINT, exp.DataType.Type.TINYINT}
)
_STAR_FILTERS = ("ilike", "except_", "replace", "rename")
# A type name DuckDB gets as is, because datatype_sql renders Snowflake's BIGINT as DECIMAL(38, 0).
_DUCKDB_BIGINT = exp.DataType(this=exp.DataType.Type.USERDEFINED, kind="BIGINT")

# A UTC offset in a strftime format, as sqlglot maps Snowflake's TZH:TZM (%:z) and TZHTZM (%z).
_STRFTIME_OFFSET = re.compile(r"(%:z|%z)")
# A numeric UTC offset at the end of a timestamp literal, e.g. " +09:00", " -0700", " Z".
_TIMESTAMP_OFFSET = re.compile(r"(\d)\s+([+-]\d{2}:?(?:\d{2})?|Z)$")

_DUCKDB_LATERAL = DuckDB.Generator.TRANSFORMS[exp.Lateral]
_DUCKDB_JSON_EXTRACT = DuckDB.Generator.TRANSFORMS[exp.JSONExtract]

_ROUND_ARG_KEYS: dict[type[Expr], tuple[str, ...]] = {
    exp.Left: ("expression",),
    exp.Right: ("expression",),
    exp.Substring: ("start", "length"),
    exp.BitwiseAnd: ("this", "expression"),
    exp.BitwiseOr: ("this", "expression"),
    exp.BitwiseXor: ("this", "expression"),
    exp.BitwiseNot: ("this",),
}
_DUCKDB_ROUND_ARG_FNS: dict[type[Expr], Callable[..., str]] = {
    cls: DuckDB.Generator.TRANSFORMS.get(cls) or getattr(DuckDB.Generator, f"{cls.key}_sql") for cls in _ROUND_ARG_KEYS
}

# Numeric-only aggregate functions that fail on VARCHAR in DuckDB -> Snowflake SQL name.
_NUMERIC_ONLY_AGGS: dict[type[Expr], str] = {
    exp.Sum: "SUM",
    exp.Avg: "AVG",
    exp.Variance: "VARIANCE",
    exp.Stddev: "STDDEV",
    exp.StddevSamp: "STDDEV_SAMP",
    exp.StddevPop: "STDDEV_POP",
    exp.VariancePop: "VARIANCE_POP",
    exp.Median: "MEDIAN",
}
_DUCKDB_NUMERIC_AGGS: dict[type[Expr], Callable[..., str]] = {
    cls: DuckDB.Generator.TRANSFORMS.get(cls)
    or getattr(DuckDB.Generator, f"{cls.key}_sql", DuckDB.Generator.function_fallback_sql)
    for cls in _NUMERIC_ONLY_AGGS
}


def _star_arg(expression: Expr) -> Expr | None:
    if not expression.is_star:
        return None
    star = expression.this if isinstance(expression, exp.Column) else expression
    if any(star.args.get(name) for name in _STAR_FILTERS):
        return None
    return expression


def _star_object_sql(gen: DuckDB.Generator, star: Expr, *, keep_nulls: bool) -> str:
    table = star.args.get("table") if isinstance(star, exp.Column) else None
    source = gen.sql(table) if table is not None else "STRUCT_PACK(*COLUMNS(*))"
    return f"TO_JSON({source})" if keep_nulls else f"_FS_GLOBAL.MAIN._FS_OBJECT_CONSTRUCT_STAR({source})"


def _object_construct_items(gen: DuckDB.Generator, items: list[tuple[Expr, Expr]], *, keep_nulls: bool) -> str:
    keys = ", ".join(gen.sql(exp.Literal.string(k.name) if isinstance(k, exp.Identifier) else k) for k, _ in items)
    vals = ", ".join(f"TO_JSON({gen.sql(v)})" for _, v in items)
    return f"_FS_GLOBAL.MAIN._FS_OBJECT_CONSTRUCT([{keys}], [{vals}], {'TRUE' if keep_nulls else 'FALSE'})"


def _struct_sql(gen: DuckDB.Generator, expression: exp.Struct) -> str:
    items: list[tuple[Expr, Expr]] = []
    for prop in expression.expressions:
        assert isinstance(prop, exp.PropertyEQ)
        items.append((prop.left, prop.right))
    return _object_construct_items(gen, items, keep_nulls=False)


def _json_object_sql(gen: DuckDB.Generator, expression: exp.JSONObject) -> str:
    if len(expression.expressions) == 1 and (star := _star_arg(expression.expressions[0])):
        return _star_object_sql(gen, star, keep_nulls=True)
    items: list[tuple[Expr, Expr]] = []
    for kv in expression.expressions:
        assert isinstance(kv, exp.JSONKeyValue)
        items.append((kv.this, kv.expression))
    return _object_construct_items(gen, items, keep_nulls=True)


def _sha2_sql(gen: DuckDB.Generator, expression: exp.SHA2 | exp.SHA2Digest) -> str:
    binary = isinstance(expression, exp.SHA2Digest)
    length = expression.args.get("length")
    if length is not None and not (isinstance(length, exp.Literal) and str(length.this) == "256"):
        return gen.func("SHA2_BINARY" if binary else "SHA2", expression.this, length)
    hashed = gen.func("SHA256", expression.this)
    return f"UNHEX({hashed})" if binary else hashed


def _convert_timezone_sql(gen: DuckDB.Generator, expression: exp.ConvertTimezone) -> str:
    if expression.args.get("source_tz") is None:
        return gen.func(
            "_FS_GLOBAL.MAIN._FS_CONVERT_TIMEZONE",
            expression.args["target_tz"],
            expression.args["timestamp"],
        )
    return DuckDB.Generator.converttimezone_sql(gen, expression)


def _time_to_str_sql(gen: DuckDB.Generator, expression: exp.TimeToStr) -> str:
    if (
        isinstance(convert := expression.this, exp.ConvertTimezone)
        and not convert.args.get("source_tz")
        and isinstance(fmt := expression.args.get("format"), exp.Literal)
        and fmt.is_string
        and fmt.this
    ):
        target_tz = convert.args["target_tz"]
        ts = exp.cast(convert.args["timestamp"].copy(), exp.DataType.Type.TIMESTAMPTZ)
        ts_sql = gen.sql(ts)
        tz_sql = gen.sql(target_tz)
        local_sql = gen.func("TIMEZONE", target_tz, ts)
        chunks = _STRFTIME_OFFSET.split(fmt.this)
        parts = [
            f"_FS_GLOBAL.MAIN._FS_TZ_OFFSET({ts_sql}, {tz_sql}, '{':' if chunk == '%:z' else ''}')"
            if chunk in ("%:z", "%z")
            else gen.func("STRFTIME", local_sql, gen.format_time(exp.TimeToStr(format=exp.Literal.string(chunk))))
            for chunk in chunks
            if chunk
        ]
        return " || ".join(parts)
    return gen.func("STRFTIME", expression.this, gen.format_time(expression))


def _flatten_sql(gen: DuckDB.Generator, expression: exp.Lateral | exp.TableFromRows) -> str | None:
    if not isinstance(expression.this, exp.Explode):
        return None
    names = ("input", "path", "outer")
    args: dict[str, Expr] = {}
    for i, arg in enumerate((expression.this.this, *expression.this.expressions)):
        if isinstance(arg, exp.Kwarg):
            args[arg.name.lower()] = arg.expression
        elif i < len(names):
            args[names[i]] = arg
    macro_args = [gen.sql(args["input"])]
    if path := args.get("path"):
        json_path = Snowflake().to_json_path(path)
        if isinstance(json_path, exp.JSONPath):
            out = ""
            for part in json_path.expressions:
                if isinstance(part, exp.JSONPathKey):
                    key = part.this
                    if key.isidentifier():
                        out = f"{out}.{key}" if out else key
                    else:
                        escaped = key.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n")
                        out += f"['{escaped}']"
                elif isinstance(part, exp.JSONPathSubscript):
                    out += f"[{part.this}]"
            path = exp.Literal.string(out)
        macro_args.append(f"path := {gen.sql(path)}")
        macro_args.append(f"json_path := {gen.sql(json_path)}")
    if outer := args.get("outer"):
        macro_args.append(f"is_outer := {gen.sql(outer)}")
    alias = gen.sql(expression, "alias")
    alias_sql = f" AS {alias}" if alias else ""
    return f"_FS_GLOBAL.MAIN._FS_FLATTEN({', '.join(macro_args)}){alias_sql}"


def _json_extract_sql(gen: DuckDB.Generator, expression: exp.JSONExtract) -> str:
    sql = _DUCKDB_JSON_EXTRACT(gen, expression)
    if not expression.same_parent and isinstance(expression.parent, (exp.Between, exp.Unary)):
        return f"({sql})"
    return sql


def _round_args_sql(gen: DuckDB.Generator, expression: Expr) -> str:
    """Round arguments to integers, as Snowflake does. DuckDB has no DECIMAL or DOUBLE overloads."""
    expression = expression.copy()
    for key in _ROUND_ARG_KEYS[type(expression)]:
        if (arg := expression.args.get(key)) and not arg.is_int and not arg.is_type("BINARY", "VARBINARY", "BLOB"):
            # DuckDB rounds a DOUBLE half to even, but a DECIMAL half away from zero like Snowflake.
            expression.set(key, exp.cast(exp.cast(arg, "DECIMAL(38, 18)"), _DUCKDB_BIGINT.copy()))
    return _DUCKDB_ROUND_ARG_FNS[type(expression)](gen, expression)


def _wrap_to_numeric(arg: Expr) -> Expr:
    if isinstance(arg, (exp.Cast, exp.TryCast, exp.ToNumber)):
        return arg
    return exp.Anonymous(this="_fs_global.main._fs_to_numeric", expressions=[arg])


def _numeric_agg_sql(gen: DuckDB.Generator, expression: Expr) -> str:
    fn_name = _NUMERIC_ONLY_AGGS[type(expression)]
    arg = expression.this
    if isinstance(expression, exp.Stddev):
        start, end = expression.meta.get("start"), expression.meta.get("end")
        if isinstance(start, int) and isinstance(end, int) and end - start + 1 == 11:
            fn_name = "STDDEV_SAMP"
    col_name = (
        f"{fn_name}({arg.sql(dialect='snowflake').upper()})"
        if isinstance(expression.parent, exp.Select) and expression.arg_key == "expressions"
        else None
    )
    copied = expression.copy()
    copied_arg = copied.this
    if isinstance(copied_arg, exp.Distinct):
        copied_arg.set("expressions", [_wrap_to_numeric(expr) for expr in copied_arg.expressions])
    else:
        wrapped = _wrap_to_numeric(copied_arg)
        # DuckDB MEDIAN truncates DECIMAL(p, 0) midpoints to integers; cast to DOUBLE.
        if isinstance(expression, exp.Median):
            wrapped = exp.cast(wrapped, exp.DataType.Type.DOUBLE)
        copied.set("this", wrapped)
    sql = _DUCKDB_NUMERIC_AGGS[type(expression)](gen, copied)
    if col_name:
        return f"{sql} AS {gen.sql(exp.Identifier(this=col_name, quoted=True))}"
    return sql


class FakesnowDuckDB(DuckDB):
    """Fakesnow's DuckDB codegen dialect (leaf SQL lowering, runtime macros, PUA identifier encoding)."""

    class Generator(DuckDB.Generator):
        RESERVED_KEYWORDS = DuckDB.Generator.RESERVED_KEYWORDS - SNOWFLAKE_RESERVED_NAMES

        TRANSFORMS: ClassVar[dict[type[Expr], Callable[..., str]]] = {
            **DuckDB.Generator.TRANSFORMS,
            exp.CurrentVersion: lambda self, _: self.sql(exp.Literal.string(SERVER_VERSION)),
            exp.Localtime: lambda self, _: "CAST(LOCALTIME AS TIME_NS)",
            exp.ToVariant: lambda self, e: self.func("TO_JSON", e.this),
            exp.SHA2: _sha2_sql,
            exp.SHA2Digest: _sha2_sql,
            exp.ConvertTimezone: _convert_timezone_sql,
            exp.TimeToStr: _time_to_str_sql,
            exp.DateAdd: dateadd_sql,
            exp.TimeAdd: dateadd_sql,
            exp.DateDiff: datediff_sql,
            exp.Struct: _struct_sql,
            exp.JSONObject: _json_object_sql,
            exp.Lateral: lambda self, e: _flatten_sql(self, e) or _DUCKDB_LATERAL(self, e),
            exp.JSONExtract: _json_extract_sql,
            **dict.fromkeys(_NUMERIC_ONLY_AGGS, _numeric_agg_sql),
            **dict.fromkeys(_ROUND_ARG_KEYS, _round_args_sql),
        }

        def identifier_sql(self, expression: exp.Identifier) -> str:
            sql = super().identifier_sql(expression)
            return encode_ident(sql) if expression.quoted and not expression.meta.get("raw") else sql

        def dynamicidentifier_sql(self, expression: exp.DynamicIdentifier) -> str:
            this = expression.this
            if this and this.is_string and "expressions" not in expression.args:
                # IDENTIFIER() holds a name, not SQL, so quote reserved words inside it like DuckDB does.
                parsed = sqlglot.maybe_parse(this.name)
                for ident in parsed.find_all(exp.Identifier):
                    if isinstance(ident.this, str):
                        ident.set("this", encode_ident(ident.this) if ident.quoted else ident.this.upper())
                return parsed.sql(DuckDB)
            return super().dynamicidentifier_sql(expression)

        def _current_db_schema_sql(self, expression: exp.CurrentDatabase | exp.CurrentSchema) -> str:
            fn, default = (
                ("current_database()", "memory")
                if isinstance(expression, exp.CurrentDatabase)
                else ("current_schema()", "main")
            )
            decoded = f"CASE WHEN {fn} = '{default}' THEN NULL ELSE {sql_decode(fn)} END"
            return f'{decoded} AS "{fn}"' if isinstance(expression.parent, exp.Select) else decoded

        currentdatabase_sql = _current_db_schema_sql
        currentschema_sql = _current_db_schema_sql

        def drop_sql(self, expression: exp.Drop) -> str:
            if (
                isinstance(kind := expression.args.get("kind"), str)
                and kind.upper() == "SCHEMA"
                and not expression.args.get("cascade")
            ):
                expression = expression.copy()
                expression.set("cascade", True)
            return super().drop_sql(expression)

        def datatype_sql(self, expression: exp.DataType) -> str:
            kind = expression.this
            if kind in _SEMI_STRUCTURED_TYPES:
                return "JSON"
            if kind in (exp.DataType.Type.BINARY, exp.DataType.Type.VARBINARY):
                # DuckDB's BLOB type does not accept a length parameter.
                return "BLOB"
            if kind in TS_FLOOR_TYPES:
                return "TIMESTAMP"
            if kind == exp.DataType.Type.TIME:
                return "TIME_NS"
            if kind == exp.DataType.Type.FLOAT:
                return "DOUBLE"
            if kind in _INTEGER_TYPES or (kind == exp.DataType.Type.DECIMAL and not expression.expressions):
                return "DECIMAL(38, 0)"
            return super().datatype_sql(expression)

        def approxquantile_sql(self, expression: exp.ApproxQuantile) -> str:
            if isinstance(expression.args.get("quantile"), exp.Placeholder):
                # DuckDB takes the rank as a REAL only, and binds a Python float as a DOUBLE.
                expression = expression.copy()
                real = exp.DataType(this=exp.DataType.Type.USERDEFINED, kind="REAL")
                expression.set("quantile", exp.cast(expression.args["quantile"], real))
            return super().approxquantile_sql(expression)

        def _like_sql(self, expression: exp.Like | exp.ILike, escape: exp.Escape | None = None) -> str:
            if not isinstance(expression.expression, (exp.Any, exp.All)):
                expression = expression.copy()
                for key in ("this", "expression"):
                    operand = expression.args[key]
                    if not operand.is_string:
                        expression.set(key, exp.cast(operand, exp.DataType.Type.VARCHAR))
            return super()._like_sql(expression, escape=escape)

        def split_sql(self, expression: exp.Split) -> str:
            return f"TO_JSON({super().split_sql(expression)})"

        def arraysize_sql(self, expression: exp.ArraySize) -> str:
            arg = self.sql(expression, "this")
            return f"CASE WHEN JSON_TYPE({arg}) = 'ARRAY' THEN JSON_ARRAY_LENGTH({arg}) END"

        def objectagg_sql(self, expression: exp.ObjectAgg) -> str:
            key = self.sql(expression, "this")
            val = self.sql(expression, "expression")
            cond = f"NOT {key} IS NULL AND NOT {val} IS NULL"
            return f"TO_JSON(MAP(LIST({key}) FILTER(WHERE {cond}), LIST({val}) FILTER(WHERE {cond})))"

        def flatten_sql(self, expression: exp.Flatten) -> str:
            return f"CAST(FLATTEN(CAST(CAST({self.sql(expression, 'this')} AS JSON) AS JSON[][])) AS JSON)"

        def arrayagg_sql(self, expression: exp.ArrayAgg) -> str:
            sql = super().arrayagg_sql(expression)
            return sql if isinstance(expression.parent, (exp.Window, exp.WithinGroup)) else f"TO_JSON({sql})"

        def withingroup_sql(self, expression: exp.WithinGroup) -> str:
            if isinstance(expression.this, exp.ArrayAgg):
                # DuckDB.Generator.withingroup_sql mutates expression.this in place, so copy first.
                sql = super().withingroup_sql(expression.copy())
                return sql if isinstance(expression.parent, exp.Window) else f"TO_JSON({sql})"
            if isinstance(expression.this, exp.PercentileCont):
                # DuckDB QUANTILE_CONT truncates DECIMAL(p, 0) midpoints to integers; cast to DOUBLE.
                copied = expression.copy()
                if isinstance(order := copied.expression, exp.Order):
                    for ordered in order.expressions:
                        ordered.set("this", exp.cast(ordered.this, exp.DataType.Type.DOUBLE))
                return super().withingroup_sql(copied)
            return super().withingroup_sql(expression)

        def window_sql(self, expression: exp.Window) -> str:
            sql = super().window_sql(expression)
            this = expression.this
            if isinstance(this, exp.ArrayAgg) or (
                isinstance(this, exp.WithinGroup) and isinstance(this.this, exp.ArrayAgg)
            ):
                return f"TO_JSON({sql})"
            return sql

        def starmap_sql(self, expression: exp.StarMap) -> str:
            if star := _star_arg(expression.this):
                return _star_object_sql(self, star, keep_nulls=False)
            return self.function_fallback_sql(expression)

        def column_sql(self, expression: exp.Column) -> str:
            if (
                isinstance(expression.this, exp.Identifier)
                and expression.this.this.upper() == "NEXTVAL"
                and expression.table
            ):
                seq_name = ".".join(self.sql(part) for part in expression.parts[:-1])
                sql = self.func("NEXTVAL", exp.Literal.string(seq_name))
                return f"{sql} AS NEXTVAL" if isinstance(expression.parent, exp.Select) else sql
            return super().column_sql(expression)

        def tonumber_sql(self, expression: exp.ToNumber) -> str:
            fmt, precision, scale = (
                expression.args.get("format"),
                expression.args.get("precision"),
                expression.args.get("scale"),
            )
            if fmt and not fmt.is_string:
                fmt, precision, scale = None, fmt, precision
            elif not precision:
                scale = None
            if fmt:
                raise NotImplementedError(f"{expression.this} with format argument")
            precision = precision or exp.Literal.number(38)
            scale = scale or exp.Literal.number(0)
            cast_kw = "TRY_CAST" if expression.args.get("safe") else "CAST"
            return f"{cast_kw}({self.sql(expression, 'this')} AS DECIMAL({self.sql(precision)}, {self.sql(scale)}))"

        def rand_sql(self, expression: exp.Rand) -> str:
            return "CAST(((RANDOM() - 0.5) * 9223372036854775807) AS BIGINT)"

        timefromparts_sql = timefromparts_sql
        datetrunc_sql = datetrunc_sql
        timestamptrunc_sql = datetrunc_sql

        def cast_sql(self, expression: exp.Cast, safe_prefix: str | None = None) -> str:
            if safe_prefix is None and is_text_cast(expression):
                if not expression.to.expressions:
                    return self.func("_fs_global.main._fs_cast_varchar", expression.this)
                expression = expression.copy()
                expression.set(
                    "this", exp.Anonymous(this="_fs_global.main._fs_cast_varchar", expressions=[expression.this])
                )
            if (
                expression.to.this in TIMESTAMP_WITH_OFFSET_TYPES
                and isinstance(expression.this, exp.Literal)
                and expression.this.is_string
                and (collapsed := _TIMESTAMP_OFFSET.sub(r"\1\2", expression.this.this)) != expression.this.this
            ):
                expression = expression.copy()
                expression.set("this", exp.Literal.string(collapsed))
            # Compute floor spec before super().cast_sql(), which mutates TIMESTAMPTZ(scale) in place.
            spec = floor_spec_for_dtype(expression.to)
            sql = super().cast_sql(expression, safe_prefix=safe_prefix)
            return floor_sql(sql, spec)

        def values_sql(self, expression: exp.Values, values_as_table: bool = True) -> str:
            if not expression.alias and expression.find_ancestor(exp.Select) and (row := expression.find(exp.Tuple)):
                expression = expression.copy()
                cols = [exp.Identifier(this=f"COLUMN{i + 1}", quoted=True) for i in range(len(row.expressions))]
                expression.set("alias", exp.TableAlias(this=exp.Identifier(this="_", quoted=False), columns=cols))
            return super().values_sql(expression, values_as_table=values_as_table)

        def anonymous_sql(self, expression: exp.Anonymous) -> str:
            if expression.name.upper() == "HAVERSINE":
                return self.func("_fs_global.main._fs_haversine", *expression.expressions)
            return super().anonymous_sql(expression)

        def tablefromrows_sql(self, expression: exp.TableFromRows) -> str:
            return _flatten_sql(self, expression) or super().tablefromrows_sql(expression)

        def jsonextractscalar_sql(self, expression: exp.JSONExtractScalar) -> str:
            sql = super().jsonextractscalar_sql(expression)
            if not expression.same_parent and isinstance(expression.parent, (exp.Between, exp.Unary)):
                return f"({sql})"
            return sql

        def regexpreplace_sql(self, expression: exp.RegexpReplace) -> str:
            if len(expression.args) > 3:
                raise NotImplementedError(
                    "REGEXP_REPLACE with additional parameters (eg: <position>, <occurrence>, <parameters>)"
                )
            return super().regexpreplace_sql(expression)


def scope_tables(scope: Scope) -> list[exp.Table]:
    """Return real (non-CTE) table references in a sqlglot Scope using Snowflake identifier rules."""
    cte_names = {
        name
        for cte_scope in scope.cte_sources.values()
        if (cte := cte_scope.expression.find_ancestor(exp.CTE))
        and (alias := cte.args.get("alias"))
        and (name := ident_logical(alias.this))
    }
    candidates = [scope.expression, *scope.tables] if isinstance(scope.expression, exp.Table) else scope.tables
    return [t for t in candidates if t.db or t.catalog or ident_logical(t.this) not in cte_names]


_ALTER_SCHEMA_RENAME_RE = re.compile(r"^\s*SCHEMA\s+(?P<rest>.+\bRENAME\s+TO\b.+)$", re.IGNORECASE | re.DOTALL)


def _to_schema_table(table: exp.Table) -> exp.Table | None:
    if table.args.get("catalog") is not None or not isinstance(table.this, exp.Identifier):
        return None
    return exp.Table(catalog=table.args.get("db"), db=table.this)


def _rewrite_alter_schema_rename(expression: Expr) -> Expr:
    if (
        not isinstance(expression, exp.Command)
        or str(expression.this).upper() != "ALTER"
        or not isinstance(expression.expression, str)
    ):
        return expression
    match = _ALTER_SCHEMA_RENAME_RE.match(expression.expression)
    if not match:
        return expression
    try:
        parsed = sqlglot.parse_one(f"ALTER TABLE {match.group('rest')}", read=_Snowflake)
    except ParseError:
        return expression
    actions = parsed.args.get("actions") or []
    if (
        not isinstance(parsed, exp.Alter)
        or not isinstance(parsed.this, exp.Table)
        or len(actions) != 1
        or not isinstance(actions[0], exp.AlterRename)
        or not isinstance(actions[0].this, exp.Table)
    ):
        return expression
    old_schema = _to_schema_table(parsed.this)
    new_schema = _to_schema_table(actions[0].this)
    if old_schema is None or new_schema is None:
        return expression
    return exp.Alter(
        this=old_schema,
        kind="SCHEMA",
        exists=bool(parsed.args.get("exists")),
        actions=[exp.AlterRename(this=new_schema)],
    )


def parse_one(command: str) -> Expr:
    try:
        expressions = [
            e for e in sqlglot.parse(command, read=_Snowflake) if e is not None and not isinstance(e, exp.Semicolon)
        ]
    except ParseError as error:
        raise syntax_error(error) from None
    if not expressions:
        raise snowflake.connector.errors.ProgrammingError(
            msg="SQL compilation error:\nEmpty SQL statement.", errno=900, sqlstate="42601"
        )
    if len(expressions) > 1:
        raise snowflake.connector.errors.ProgrammingError(
            msg=f"Actual statement count {len(expressions)} did not match the desired statement count 1.",
            errno=8,
            sqlstate="0A000",
        )
    return _rewrite_alter_schema_rename(expressions[0])


def statement_type_of(expression: Expr) -> StatementType:
    """Return Snowflake's StatementType for a parsed AST."""
    return _STATEMENT_TYPES.get(type(expression), StatementType.UNKNOWN)


def syntax_error(error: ParseError) -> snowflake.connector.errors.ProgrammingError:
    # Strip terminal highlighting from SQLGlot's error message.
    message = str(error).replace("\x1b[4m", "").replace("\x1b[0m", "")
    return snowflake.connector.errors.ProgrammingError(msg=message, errno=1003, sqlstate="42000")


def _option_value(value: Expr | None) -> Any:  # noqa: ANN401
    """Convert an option value expression to a Python value."""
    if isinstance(value, exp.Literal):
        return value.this if value.is_string else int(value.this)
    if isinstance(value, exp.Boolean):
        return value.this
    if isinstance(value, exp.Paren):
        return [_option_value(value.this)]
    if isinstance(value, exp.Tuple):
        return [_option_value(expression) for expression in value.expressions]
    if isinstance(value, exp.Var):
        return value.this
    raise NotImplementedError(f"{value.__class__.__name__} as an option value")


def parse_options(properties: Iterable[Expr]) -> dict[str, Any]:
    """Convert SQL option properties to a dict of uppercase names and Python values."""
    options: dict[str, Any] = {}
    for prop in properties:
        if isinstance(prop, exp.TemporaryProperty):
            continue
        if isinstance(prop, exp.SchemaCommentProperty):
            options["COMMENT"] = _option_value(prop.this)
            continue
        assert isinstance(prop, exp.Property), f"{prop.__class__} is not a Property"
        assert isinstance(prop.this, exp.Var), f"{prop.this.__class__} is not a Var"
        options[prop.this.name.upper()] = _option_value(prop.args.get("value"))
    return options
