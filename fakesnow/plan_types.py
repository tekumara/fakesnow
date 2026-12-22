"""Abstract interpretation over DuckDB's bound logical plan to recover erased TIMESTAMP_TZ types.

DuckDB collapses Snowflake's TIMESTAMP_LTZ and TIMESTAMP_TZ onto a single type (TIMESTAMP WITH TIME ZONE).
Because Snowflake's coercion lattice is NULL < TIMESTAMP_LTZ < TIMESTAMP_TZ, DuckDB TIMESTAMPTZ defaults
to TIMESTAMP_LTZ and TIMESTAMP_TZ propagates as a boolean taint (True = TIMESTAMP_TZ, False = TIMESTAMP_LTZ).
Rather than re-implementing SQL scoping, star expansion, and view resolution in Python, we run DuckDB's
own binder via ``json_serialize_plan(..., optimize := false)`` only when a query outputs a TIMESTAMPTZ
column, and propagate taint bottom-up from catalog metadata (_fs_columns_ext) and zero-cost SQL marker
macros (_fs_ltz / _fs_tz).
"""

from __future__ import annotations

import json
from dataclasses import replace
from typing import TYPE_CHECKING, Any

import duckdb
from duckdb import DuckDBPyConnection
from sqlglot import Expr, exp

from fakesnow.dialect import FakesnowDuckDB
from fakesnow.types import Column, TypeKind

if TYPE_CHECKING:
    from fakesnow.catalog import Catalog

TIMESTAMPTZ_DUCKDB = "TIMESTAMP WITH TIME ZONE"
TIMESTAMP_TZ = "TIMESTAMP_TZ"

_MARKERS: dict[str, bool] = {
    "__fs_ltz__": False,
    "__fs_tz__": True,
}

# Aggregates whose return value comes solely from their first (value) argument, not their sort-key argument.
_VALUE_FIRST_FUNCS: frozenset[str] = frozenset(
    {
        "arg_min",
        "arg_max",
        "arg_min_null",
        "arg_max_null",
        "min_by",
        "max_by",
    }
)


def _is_marked(expression: Expr) -> bool:
    return isinstance(expression.parent, exp.Anonymous) and expression.parent.name.lower() in (
        "_fs_global.main._fs_ltz",
        "_fs_global.main._fs_tz",
    )


def _marker_is_tz(expr: dict[str, Any]) -> bool | None:
    """Detect CASE WHEN '__fs_ltz__'/'__fs_tz__' IS NOT NULL THEN <val> END from _fs_ltz/_fs_tz macros."""
    checks = expr.get("case_checks") or []
    if len(checks) != 1:
        return None
    when = checks[0].get("when_expr") or {}
    if when.get("type") != "OPERATOR_IS_NOT_NULL":
        return None
    children = when.get("children") or []
    if len(children) != 1 or children[0].get("expression_class") != "BOUND_CONSTANT":
        return None
    value = (children[0].get("value") or {}).get("value")
    return _MARKERS.get(value) if isinstance(value, str) else None


def mark_tz_casts(expression: Expr) -> Expr:
    """Wrap TIMESTAMP_LTZ / TIMESTAMP_TZ casts, StrToTime, and 2-arg ConvertTimezone in marker macros.

    DuckDB collapses both Snowflake types onto TIMESTAMPTZ. Wrapping casts in _fs_ltz / _fs_tz
    preserves the Snowflake type in DuckDB's unoptimized bound logical plan while DuckDB's
    constant folder eliminates the wrapper before execution.
    """
    if _is_marked(expression):
        return expression

    if isinstance(expression, exp.Cast) and expression.to.this in (
        exp.DataType.Type.TIMESTAMPLTZ,
        exp.DataType.Type.TIMESTAMPTZ,
    ):
        marker = (
            "_fs_global.main._fs_ltz"
            if expression.to.this == exp.DataType.Type.TIMESTAMPLTZ
            else "_fs_global.main._fs_tz"
        )
        expression.set("this", expression.this.transform(mark_tz_casts, copy=False))
        expression.set("to", exp.DataType(this=exp.DataType.Type.TIMESTAMPTZ))
        return exp.Anonymous(this=marker, expressions=[expression])

    if (
        isinstance(expression, exp.StrToTime)
        and isinstance(target := expression.args.get("target_type"), exp.DataType)
        and target.this in (exp.DataType.Type.TIMESTAMPLTZ, exp.DataType.Type.TIMESTAMPTZ)
    ):
        marker = (
            "_fs_global.main._fs_ltz" if target.this == exp.DataType.Type.TIMESTAMPLTZ else "_fs_global.main._fs_tz"
        )
        expression.set("this", expression.this.transform(mark_tz_casts, copy=False))
        return exp.Anonymous(this=marker, expressions=[expression])

    if isinstance(expression, exp.ConvertTimezone) and expression.args.get("source_tz") is None:
        if isinstance(ts := expression.args.get("timestamp"), Expr):
            expression.set("timestamp", ts.transform(mark_tz_casts, copy=False))
        return exp.Anonymous(this="_fs_global.main._fs_tz", expressions=[expression])

    return expression


def infer_query_is_tz(
    duck_conn: DuckDBPyConnection,
    catalog: Catalog,
    expression: Expr,
) -> list[bool] | None:
    """Infer whether each output column of a bound SQL expression is TIMESTAMP_TZ (True) vs TIMESTAMP_LTZ (False).

    Returns a list aligned with the query's output columns, or None if the plan cannot be serialized.
    """
    sql = expression.copy().transform(mark_tz_casts, copy=False).sql(dialect=FakesnowDuckDB)
    escaped = sql.replace("'", "''")
    try:
        rows = duck_conn.sql(f"SELECT json_serialize_plan('{escaped}', optimize := false)").limit(1).fetchall()
    except duckdb.Error:
        return None
    if not rows:
        return None

    plan = json.loads(rows[0][0])
    if plan.get("error") or not plan.get("plans"):
        return None

    table_cache: dict[tuple[str, str, str], set[str]] = {}
    cte_env: dict[int, list[bool]] = {}

    def eval_expr(expr: dict[str, Any], slots: list[bool]) -> bool:
        ec = expr.get("expression_class")
        et = expr.get("type")

        if ec == "BOUND_REF":
            idx = expr.get("index")
            return slots[idx] if isinstance(idx, int) and 0 <= idx < len(slots) else False

        if ec == "BOUND_CASE":
            if (marked := _marker_is_tz(expr)) is not None:
                return marked
            branches = [chk["then_expr"] for chk in expr.get("case_checks") or ()]
            if isinstance(else_expr := expr.get("else_expr"), dict):
                branches.append(else_expr)
            return any(eval_expr(b, slots) for b in branches)

        if et == "OPERATOR_CAST":
            if (expr.get("return_type") or {}).get("id") != TIMESTAMPTZ_DUCKDB:
                return False
            child = expr.get("child") or next(iter(expr.get("children") or ()), None)
            return eval_expr(child, slots) if isinstance(child, dict) else False

        if et == "OPERATOR_COALESCE":
            return any(eval_expr(c, slots) for c in expr.get("children") or ())

        if ec in ("BOUND_FUNCTION", "BOUND_AGGREGATE", "BOUND_WINDOW"):
            if (expr.get("return_type") or {}).get("id") != TIMESTAMPTZ_DUCKDB:
                return False
            fn_children = expr.get("children") or ()
            qpath = (expr.get("qname") or {}).get("path") or []
            if qpath and str(qpath[-1]).lower() in _VALUE_FIRST_FUNCS:
                return bool(fn_children) and eval_expr(fn_children[0], slots)
            return any(eval_expr(c, slots) for c in fn_children)

        return False

    def eval_op(node: dict[str, Any]) -> list[bool]:
        op = node.get("type")
        children = node.get("children") or []

        if op == "LOGICAL_GET":
            fd = node.get("function_data") or {}
            key = (str(fd.get("catalog") or ""), str(fd.get("schema") or ""), str(fd.get("table") or ""))
            if key not in table_cache:
                table_cache[key] = catalog.lookup_tz_columns(*key)
            tz_cols = table_cache[key]
            names = node.get("names") or []
            returned_types = node.get("returned_types") or []
            col_idxs = node.get("column_indexes") or []
            indices = [ci["index"] for ci in col_idxs] if col_idxs else range(len(names))
            return [
                0 <= idx < len(names)
                and (returned_types[idx] or {}).get("id") == TIMESTAMPTZ_DUCKDB
                and str(names[idx]) in tz_cols
                for idx in indices
            ]

        if op in ("LOGICAL_DUMMY_SCAN", "LOGICAL_EMPTY_RESULT"):
            return []

        if op == "LOGICAL_EXPRESSION_GET":
            rows_exprs = node.get("expressions") or []
            if not rows_exprs:
                return []
            return [any(eval_expr(row[i], []) for row in rows_exprs) for i in range(len(rows_exprs[0]))]

        if op == "LOGICAL_PROJECTION":
            child_slots = eval_op(children[0]) if children else []
            return [eval_expr(e, child_slots) for e in (node.get("expressions") or [])]

        if op == "LOGICAL_WINDOW":
            child_slots = eval_op(children[0]) if children else []
            return child_slots + [eval_expr(e, child_slots) for e in (node.get("expressions") or [])]

        if op == "LOGICAL_AGGREGATE_AND_GROUP_BY":
            child_slots = eval_op(children[0]) if children else []
            groups = [eval_expr(g, child_slots) for g in (node.get("groups") or [])]
            aggs = [eval_expr(a, child_slots) for a in (node.get("expressions") or [])]
            return groups + aggs

        if op in ("LOGICAL_UNION", "LOGICAL_INTERSECT", "LOGICAL_EXCEPT"):
            return [a or b for a, b in zip(eval_op(children[0]), eval_op(children[1]), strict=True)]

        if op in (
            "LOGICAL_COMPARISON_JOIN",
            "LOGICAL_CROSS_PRODUCT",
            "LOGICAL_ANY_JOIN",
            "LOGICAL_ASOF_JOIN",
            "LOGICAL_DELIM_JOIN",
        ):
            left = eval_op(children[0])
            right = eval_op(children[1])
            if lmap := node.get("left_projection_map"):
                left = [left[i] for i in lmap if 0 <= i < len(left)]
            if rmap := node.get("right_projection_map"):
                right = [right[i] for i in rmap if 0 <= i < len(right)]
            join_type = node.get("join_type")
            if join_type in ("SEMI", "ANTI"):
                return left
            if join_type in ("RIGHT_SEMI", "RIGHT_ANTI"):
                return right
            if join_type == "MARK":
                return [*left, False]
            return left + right

        if op == "LOGICAL_MATERIALIZED_CTE":
            cte_env[node["table_index"]] = eval_op(children[0])
            return eval_op(children[1])

        if op == "LOGICAL_RECURSIVE_CTE":
            tidx = node["table_index"]
            base_slots = eval_op(children[0])
            cte_env[tidx] = base_slots
            merged = [a or b for a, b in zip(base_slots, eval_op(children[1]), strict=True)]
            cte_env[tidx] = merged
            return merged

        if op == "LOGICAL_CTE_REF":
            return list(cte_env.get(node["cte_index"], []))

        return eval_op(children[0]) if children else []

    return eval_op(plan["plans"][0])


def resolve_tz_columns(
    duck_conn: DuckDBPyConnection,
    catalog: Catalog,
    expression: Expr,
    columns: tuple[Column, ...],
) -> tuple[Column, ...]:
    """Refine DuckDB TIMESTAMP_LTZ columns to TIMESTAMP_TZ where inferred from the bound plan."""
    if not any(col.type.kind == TypeKind.TIMESTAMP_LTZ for col in columns):
        return columns

    inferred = infer_query_is_tz(duck_conn, catalog, expression)
    if inferred is None or len(inferred) != len(columns):
        return columns

    return tuple(
        replace(col, type=replace(col.type, kind=TypeKind.TIMESTAMP_TZ))
        if col.type.kind == TypeKind.TIMESTAMP_LTZ and is_tz
        else col
        for col, is_tz in zip(columns, inferred, strict=True)
    )
