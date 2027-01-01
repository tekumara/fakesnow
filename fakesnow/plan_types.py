"""DuckDB binder oracle for erased Snowflake column metadata recovery.

DuckDB erases TIMESTAMP_TZ vs TIMESTAMP_LTZ, temporal fractional-second scale (0..9), and declared
VARCHAR(n)/BINARY(n) lengths. Rather than re-implementing SQL scoping, star expansion, and binding
in Python, we run DuckDB's own binder via ``json_serialize_plan(..., optimize := false)`` on a
throwaway plan-only SQL copy with inline CASE sentinels—keeping executed SQL and stored view
definitions clean.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import replace
from functools import reduce
from typing import TYPE_CHECKING, Any

import duckdb
from duckdb import DuckDBPyConnection
from sqlglot import Expr, exp
from sqlglot.optimizer.scope import traverse_scope

from fakesnow.backend import decode_ident, ident_logical
from fakesnow.dialect import FakesnowDuckDB
from fakesnow.temporal import (
    DATETIME_DATA_TYPES,
    TIMESTAMP_WITH_OFFSET_TYPES,
    dtype_param_int,
    temporal_scale_param,
)
from fakesnow.types import (
    DEFAULT_BINARY_LENGTH,
    DEFAULT_TIME_SCALE,
    DEFAULT_VARCHAR_LENGTH,
    EMPTY_COLUMN_META,
    TEMPORAL_KINDS,
    Column,
    ColumnMeta,
    TypeKind,
)

if TYPE_CHECKING:
    from fakesnow.catalog import Catalog

_TIMESTAMPTZ_DUCKDB = "TIMESTAMP WITH TIME ZONE"

_LENGTH_DEFAULTS: dict[exp.DataType.Type, int] = {
    exp.DataType.Type.VARCHAR: DEFAULT_VARCHAR_LENGTH,
    exp.DataType.Type.TEXT: DEFAULT_VARCHAR_LENGTH,
    exp.DataType.Type.BINARY: DEFAULT_BINARY_LENGTH,
    exp.DataType.Type.VARBINARY: DEFAULT_BINARY_LENGTH,
}
# Aggregates and windows returning a verbatim input element (preserving data_type, length, and scale).
_VALUE_FIRST_FUNCS = frozenset(
    {
        "min",
        "max",
        "any_value",
        "first",
        "last",
        "arbitrary",
        "arg_min",
        "arg_max",
        "arg_min_null",
        "arg_max_null",
        "min_by",
        "max_by",
    }
)
_VALUE_FIRST_WINDOWS = frozenset({"WINDOW_FIRST_VALUE", "WINDOW_LAST_VALUE", "WINDOW_NTH_VALUE"})
_LAG_LEAD_WINDOWS = frozenset({"WINDOW_LAG", "WINDOW_LEAD"})

# Abstract slot value: None = untyped NULL (bottom); ColumnMeta = non-null expression.
_Slot = ColumnMeta | None


def column_meta_from_dtype(dtype: exp.DataType) -> ColumnMeta:
    """Extract non-default erased Snowflake ColumnMeta from a SQLGlot DataType AST node."""
    if (default_len := _LENGTH_DEFAULTS.get(dtype.this)) is not None:
        raw_len = dtype_param_int(dtype)
        length = raw_len if raw_len is not None and raw_len != default_len else None
        is_fixed = False if dtype.this == exp.DataType.Type.VARBINARY else None
        return ColumnMeta(length=length, is_fixed=is_fixed)
    if dtype.this in DATETIME_DATA_TYPES:
        scale = temporal_scale_param(dtype)
        data_type = TypeKind.TIMESTAMP_TZ if dtype.this == exp.DataType.Type.TIMESTAMPTZ else None
        return ColumnMeta(
            data_type=data_type,
            scale=scale if scale is not None and scale != DEFAULT_TIME_SCALE else None,
        )
    return EMPTY_COLUMN_META


def _join(a: _Slot, b: _Slot) -> _Slot:
    if a is None:
        return b
    if b is None:
        return a
    return a.join(b)


def _join_all(items: Iterable[_Slot]) -> _Slot:
    return reduce(_join, items, None)


def wrap_sentinel(tag: str, expr: Expr) -> exp.Case:
    """Wrap expr in a non-volatile, non-foldable CASE sentinel so DuckDB retains its bound type."""
    cond = exp.And(
        this=exp.Is(this=exp.Literal.string(tag), expression=exp.Null()),
        expression=exp.Subquery(this=exp.select(exp.Boolean(this=False))),
    )
    return exp.Case(ifs=[exp.If(this=cond, true=exp.Null())], default=expr)


def sentinel_tag(expr: dict[str, Any]) -> str | None:
    """Return the sentinel tag from a BOUND_CASE emitted by wrap_sentinel, or None."""
    checks = expr.get("case_checks") or []
    if len(checks) != 1:
        return None
    when = checks[0].get("when_expr") or {}
    if when.get("type") == "CONJUNCTION_AND":
        and_children = when.get("children") or []
        when = and_children[0] if and_children else {}
    children = when.get("children") or []
    if (
        when.get("type") != "OPERATOR_IS_NULL"
        or len(children) != 1
        or children[0].get("expression_class") != "BOUND_CONSTANT"
    ):
        return None
    value = (children[0].get("value") or {}).get("value")
    return value if isinstance(value, str) else None


def _marker_meta(expr: dict[str, Any], markers: dict[str, ColumnMeta]) -> ColumnMeta | None:
    tag = sentinel_tag(expr)
    return markers.get(tag) if tag is not None else None


def serialize_plan(duck_conn: DuckDBPyConnection, expression: Expr) -> dict[str, Any] | None:
    """Serialize DuckDB's unoptimized logical plan JSON for a query/DML AST."""
    escaped = expression.sql(dialect=FakesnowDuckDB).replace("'", "''")
    try:
        rows = duck_conn.sql(f"SELECT json_serialize_plan('{escaped}', optimize := false)").limit(1).fetchall()
    except duckdb.Error:
        return None
    if not rows:
        return None
    plan = json.loads(rows[0][0])
    return None if plan.get("error") or not plan.get("plans") else plan


def _node_erasable_meta(node: Expr) -> ColumnMeta | None:
    """Return ColumnMeta for an AST node that introduces or resets erased metadata, or None otherwise."""
    if isinstance(node, exp.Cast) and (node.to.this in _LENGTH_DEFAULTS or node.to.this in DATETIME_DATA_TYPES):
        return column_meta_from_dtype(node.to)
    if (
        isinstance(node, exp.StrToTime)
        and isinstance(target := node.args.get("target_type"), exp.DataType)
        and target.this in TIMESTAMP_WITH_OFFSET_TYPES
    ):
        return column_meta_from_dtype(target)
    if isinstance(node, exp.ConvertTimezone) and node.args.get("source_tz") is None:
        return ColumnMeta(data_type=TypeKind.TIMESTAMP_TZ)
    return None


def _has_erasable_expr(
    expression: Expr,
    *,
    include_scale: bool = True,
    include_tz: bool = True,
    include_length: bool = True,
) -> bool:
    """Return True if expression contains an AST node that can introduce non-default ColumnMeta."""
    for node in expression.find_all(exp.Cast, exp.StrToTime, exp.ConvertTimezone):
        meta = _node_erasable_meta(node)
        if not meta:
            continue
        if (
            (include_scale and meta.scale is not None)
            or (include_tz and meta.data_type is not None)
            or (include_length and meta.length is not None)
        ):
            return True
    return False


def infer_column_types(
    duck_conn: DuckDBPyConnection,
    catalog: Catalog,
    expression: Expr,
    *,
    current_database: str | None = None,
    current_schema: str | None = None,
) -> list[ColumnMeta] | None:
    """Infer erased Snowflake ColumnMeta overrides per output column of a bound SQL expression."""
    if not (
        (catalog.may_have_column_meta() and expression.find(exp.Table) is not None) or _has_erasable_expr(expression)
    ):
        return None
    return _infer_column_types(
        duck_conn,
        catalog,
        expression,
        current_database=current_database,
        current_schema=current_schema,
    )


def _infer_column_types(
    duck_conn: DuckDBPyConnection,
    catalog: Catalog,
    expression: Expr,
    *,
    current_database: str | None = None,
    current_schema: str | None = None,
) -> list[ColumnMeta] | None:
    markers: dict[str, ColumnMeta] = {}
    marker_keys: dict[tuple[str, ColumnMeta], str] = {}

    def wrap_marker(expr: Expr, meta: ColumnMeta) -> exp.Case:
        cache_key = (expr.sql(dialect=FakesnowDuckDB), meta)
        if (key := marker_keys.get(cache_key)) is None:
            key = f"__fs_{len(markers)}__"
            marker_keys[cache_key] = key
            markers[key] = meta
        return wrap_sentinel(key, expr)

    def mark_expressions(node: Expr) -> Expr:
        meta = _node_erasable_meta(node)
        if meta is None:
            return node
        if isinstance(node, exp.ConvertTimezone):
            if isinstance(ts := node.args.get("timestamp"), Expr):
                node.set("timestamp", ts.transform(mark_expressions, copy=False))
            return wrap_marker(node, meta)
        node.set("this", node.this.transform(mark_expressions, copy=False))
        if isinstance(node, exp.Cast) and node.to.this in TIMESTAMP_WITH_OFFSET_TYPES:
            node.set("to", exp.DataType(this=exp.DataType.Type.TIMESTAMPTZ))
        return wrap_marker(node, meta)

    plan_ast = expression.copy().transform(mark_expressions, copy=False)
    for scope in traverse_scope(plan_ast):
        for source in list(scope.sources.values()):
            if not isinstance(source, exp.Table):
                continue
            view_cols = catalog.view_column_meta(source, current_database, current_schema)
            if not view_cols:
                continue
            logical_name = ident_logical(source.this) or source.name
            alias = source.args.get("alias") or exp.TableAlias(this=exp.Identifier(this=logical_name, quoted=True))
            orig_catalog, orig_db = ident_logical(source.args.get("catalog")), ident_logical(source.args.get("db"))
            if orig_catalog or orig_db:
                for col in scope.columns:
                    if ident_logical(col.args.get("table")) == logical_name and (
                        ident_logical(col.args.get("db")) == orig_db
                        or ident_logical(col.args.get("catalog")) == orig_catalog
                    ):
                        col.set("catalog", None)
                        col.set("db", None)
            replacements = [
                exp.Alias(
                    this=wrap_marker(exp.Column(this=exp.Identifier(this=col, quoted=True)), meta),
                    alias=exp.Identifier(this=col, quoted=True),
                )
                for col, meta in view_cols.items()
            ]
            table_ref = source.copy()
            table_ref.set("alias", None)
            source.replace(
                exp.Subquery(
                    this=exp.Select(expressions=[exp.Star(replace=replacements)]).from_(table_ref), alias=alias
                )
            )

    plan = serialize_plan(duck_conn, plan_ast)
    if plan is None:
        return None

    table_cache: dict[tuple[str, str, str], dict[str, ColumnMeta]] = {}
    cte_env: dict[int, list[_Slot]] = {}

    def eval_expr(expr: dict[str, Any], slots: list[_Slot]) -> _Slot:
        ec, et = expr.get("expression_class"), expr.get("type")

        if ec == "BOUND_REF":
            idx = expr.get("index")
            return slots[idx] if isinstance(idx, int) and 0 <= idx < len(slots) else EMPTY_COLUMN_META

        if ec == "BOUND_CONSTANT":
            return None if (expr.get("value") or {}).get("is_null") else EMPTY_COLUMN_META

        if ec == "BOUND_CASE":
            if (marked := _marker_meta(expr, markers)) is not None:
                return marked
            branches = [chk["then_expr"] for chk in expr.get("case_checks") or ()]
            if isinstance(else_expr := expr.get("else_expr"), dict):
                branches.append(else_expr)
            return _join_all(eval_expr(b, slots) for b in branches)

        if et == "OPERATOR_CAST":
            child = expr.get("child") or next(iter(expr.get("children") or ()), None)
            if not isinstance(child, dict):
                return EMPTY_COLUMN_META
            child_meta = eval_expr(child, slots)
            if child_meta is None:
                return None
            return child_meta.for_duckdb_type(str((expr.get("return_type") or {}).get("id") or ""))

        if et == "OPERATOR_COALESCE":
            return _join_all(eval_expr(c, slots) for c in expr.get("children") or ())

        if ec in ("BOUND_FUNCTION", "BOUND_AGGREGATE", "BOUND_WINDOW"):
            fn_children = expr.get("children") or ()
            qpath = (expr.get("qname") or {}).get("path") or []
            if et in _LAG_LEAD_WINDOWS and fn_children:
                arg0 = eval_expr(fn_children[0], slots)
                return _join(arg0, eval_expr(fn_children[2], slots)) if len(fn_children) >= 3 else arg0
            if (et in _VALUE_FIRST_WINDOWS or (qpath and str(qpath[-1]).lower() in _VALUE_FIRST_FUNCS)) and fn_children:
                return eval_expr(fn_children[0], slots)
            if (expr.get("return_type") or {}).get("id") == _TIMESTAMPTZ_DUCKDB and any(
                (m := eval_expr(c, slots)) is not None and m.data_type == TypeKind.TIMESTAMP_TZ for c in fn_children
            ):
                return ColumnMeta(data_type=TypeKind.TIMESTAMP_TZ)

        return EMPTY_COLUMN_META

    def eval_op(node: dict[str, Any]) -> list[_Slot]:
        op, children = node.get("type"), node.get("children") or []

        if op == "LOGICAL_GET":
            fd = node.get("function_data") or {}
            key = (str(fd.get("catalog") or ""), str(fd.get("schema") or ""), str(fd.get("table") or ""))
            if key not in table_cache:
                table_cache[key] = catalog.relation_column_meta(*key)
            overrides = table_cache[key]
            names, returned_types, col_idxs = (
                node.get("names") or [],
                node.get("returned_types") or [],
                node.get("column_indexes") or [],
            )
            indices = [ci["index"] for ci in col_idxs] if col_idxs else range(len(names))
            return [
                overrides.get(decode_ident(str(names[idx])), EMPTY_COLUMN_META).for_duckdb_type(
                    str((returned_types[idx] or {}).get("id") or "")
                )
                if 0 <= idx < len(names)
                else EMPTY_COLUMN_META
                for idx in indices
            ]

        if op in ("LOGICAL_DUMMY_SCAN", "LOGICAL_EMPTY_RESULT"):
            return []

        if op == "LOGICAL_EXPRESSION_GET":
            rows_exprs = node.get("expressions") or []
            return (
                [_join_all(eval_expr(row[i], []) for row in rows_exprs) for i in range(len(rows_exprs[0]))]
                if rows_exprs
                else []
            )

        if op == "LOGICAL_PROJECTION":
            child_slots = eval_op(children[0]) if children else []
            return [eval_expr(e, child_slots) for e in (node.get("expressions") or [])]

        if op == "LOGICAL_WINDOW":
            child_slots = eval_op(children[0]) if children else []
            return child_slots + [eval_expr(e, child_slots) for e in (node.get("expressions") or [])]

        if op == "LOGICAL_AGGREGATE_AND_GROUP_BY":
            child_slots = eval_op(children[0]) if children else []
            return [eval_expr(g, child_slots) for g in (node.get("groups") or [])] + [
                eval_expr(a, child_slots) for a in (node.get("expressions") or [])
            ]

        if op in ("LOGICAL_UNION", "LOGICAL_INTERSECT", "LOGICAL_EXCEPT"):
            return [_join(a, b) for a, b in zip(eval_op(children[0]), eval_op(children[1]), strict=True)]

        if op in (
            "LOGICAL_COMPARISON_JOIN",
            "LOGICAL_CROSS_PRODUCT",
            "LOGICAL_ANY_JOIN",
            "LOGICAL_ASOF_JOIN",
            "LOGICAL_DELIM_JOIN",
        ):
            left, right = eval_op(children[0]), eval_op(children[1])
            if lmap := node.get("left_projection_map"):
                left = [left[i] for i in lmap if 0 <= i < len(left)]
            if rmap := node.get("right_projection_map"):
                right = [right[i] for i in rmap if 0 <= i < len(right)]
            join_type = node.get("join_type")
            if join_type in ("SEMI", "ANTI"):
                return left
            if join_type in ("RIGHT_SEMI", "RIGHT_ANTI"):
                return right
            return [*left, EMPTY_COLUMN_META] if join_type == "MARK" else left + right

        if op == "LOGICAL_MATERIALIZED_CTE":
            cte_env[node["table_index"]] = eval_op(children[0])
            return eval_op(children[1])

        if op == "LOGICAL_RECURSIVE_CTE":
            tidx = node["table_index"]
            base_slots = eval_op(children[0])
            cte_env[tidx] = base_slots
            merged = [_join(a, b) for a, b in zip(base_slots, eval_op(children[1]), strict=True)]
            cte_env[tidx] = merged
            return merged

        if op == "LOGICAL_CTE_REF":
            return list(cte_env.get(node["cte_index"], []))

        return eval_op(children[0]) if children else []

    return [slot or EMPTY_COLUMN_META for slot in eval_op(plan["plans"][0])]


def refine_columns(
    duck_conn: DuckDBPyConnection,
    catalog: Catalog,
    expression: Expr,
    columns: tuple[Column, ...],
    *,
    current_database: str | None = None,
    current_schema: str | None = None,
) -> tuple[Column, ...]:
    """Refine DuckDB columns with erased Snowflake type kind (LTZ vs TZ), scale (0..9), and length."""
    needs_scale = any(col.type.kind in TEMPORAL_KINDS for col in columns)
    needs_tz = any(col.type.kind == TypeKind.TIMESTAMP_LTZ for col in columns)
    needs_length = any(col.type.kind in (TypeKind.TEXT, TypeKind.BINARY) for col in columns)
    if not (needs_scale or needs_length):
        return columns

    needs_catalog = (
        catalog.may_have_refinable_meta(
            include_scale=needs_scale,
            include_tz=needs_tz,
            include_length=needs_length,
        )
        and expression.find(exp.Table) is not None
    )
    if not needs_catalog and not _has_erasable_expr(
        expression,
        include_scale=needs_scale,
        include_tz=needs_tz,
        include_length=needs_length,
    ):
        return columns

    inferred = _infer_column_types(
        duck_conn,
        catalog,
        expression,
        current_database=current_database,
        current_schema=current_schema,
    )
    if inferred is None or len(inferred) != len(columns):
        return columns

    return tuple(replace(col, type=col.type.apply_meta(meta)) for col, meta in zip(columns, inferred, strict=True))
