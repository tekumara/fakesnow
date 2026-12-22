"""Abstract interpretation over DuckDB's bound logical plan to recover erased Snowflake types.

DuckDB collapses Snowflake's TIMESTAMP_LTZ and TIMESTAMP_TZ onto a single physical/logical type
(TIMESTAMP WITH TIME ZONE). Rather than re-implementing SQL scoping, star expansion, and view
resolution in Python, we run DuckDB's own binder via ``json_serialize_plan(..., optimize := false)``
only when a query outputs a TIMESTAMP WITH TIME ZONE column, and propagate Snowflake type tags
bottom-up from catalog metadata (_fs_columns_ext) and zero-cost SQL marker macros (_fs_ltz/_fs_tz).
"""

from __future__ import annotations

import json
from dataclasses import replace
from typing import TYPE_CHECKING, Any

import duckdb
from duckdb import DuckDBPyConnection
from sqlglot import Expr, exp

from fakesnow.catalog.store import TEMP_CATALOG, TEMP_CATALOG_TABLE, TEMP_LOAD_HISTORY_TABLE, TEMP_SCHEMA
from fakesnow.dialect import FakesnowDuckDB
from fakesnow.types import Column, TypeKind

if TYPE_CHECKING:
    from fakesnow.catalog import Catalog

TIMESTAMPTZ_DUCKDB = "TIMESTAMP WITH TIME ZONE"
TIMESTAMP_LTZ = "TIMESTAMP_LTZ"
TIMESTAMP_TZ = "TIMESTAMP_TZ"

_MARKERS: dict[str, str] = {
    "__fs_ltz__": TIMESTAMP_LTZ,
    "__fs_tz__": TIMESTAMP_TZ,
}

# DuckDB functions whose TIMESTAMPTZ return value inherits the LTZ/TZ flavor of their timestamp input.
_PRESERVE_FUNCS: frozenset[str] = frozenset(
    {
        "date_trunc",
        "_fs_date_trunc",
        "date_add",
        "+",
        "-",
        "time_bucket",
        "min",
        "max",
        "any_value",
        "first",
        "last",
        "greatest",
        "least",
        "arg_min",
        "arg_max",
        "arg_min_null",
        "arg_max_null",
    }
)

_CURRENT_TIME_FUNCS: frozenset[str] = frozenset(
    {
        "get_current_timestamp",
        "current_timestamp",
        "now",
        "transaction_timestamp",
    }
)

_INTERNAL_TEMP_LTZ_TABLES: frozenset[str] = frozenset(
    {
        TEMP_CATALOG_TABLE,
        TEMP_LOAD_HISTORY_TABLE,
    }
)


def _join_tag(left: str | None, right: str | None) -> str | None:
    """Snowflake timestamp coercion lattice: None (untyped NULL) < TIMESTAMP_LTZ < TIMESTAMP_TZ."""
    if left is None:
        return right
    if right is None:
        return left
    return TIMESTAMP_TZ if (left == TIMESTAMP_TZ or right == TIMESTAMP_TZ) else TIMESTAMP_LTZ


def _marker_tag(expr: dict[str, Any]) -> str | None:
    """Detect CASE WHEN '__fs_ltz__'/'__fs_tz__' IS NOT NULL THEN <val> END from _fs_ltz/_fs_tz macros."""
    if expr.get("expression_class") != "BOUND_CASE":
        return None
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


def _is_internal_ltz_source(catalog_name: str, schema_name: str, table_name: str) -> bool:
    return (
        catalog_name == "_fs_global"
        or schema_name == "_fs_information_schema"
        or (catalog_name == TEMP_CATALOG and schema_name == TEMP_SCHEMA and table_name in _INTERNAL_TEMP_LTZ_TABLES)
    )


def mark_tz_casts(expression: Expr) -> Expr:
    """Wrap TIMESTAMP_LTZ / TIMESTAMP_TZ casts in zero-cost SQL marker macros.

    DuckDB collapses both Snowflake types onto TIMESTAMPTZ. Wrapping casts in _fs_ltz / _fs_tz
    preserves the Snowflake type in DuckDB's unoptimized bound logical plan while DuckDB's
    constant folder eliminates the wrapper before execution.
    """
    if (
        isinstance(expression, exp.Cast)
        and expression.to.this in (exp.DataType.Type.TIMESTAMPLTZ, exp.DataType.Type.TIMESTAMPTZ)
        and not (
            isinstance(expression.parent, exp.Anonymous)
            and expression.parent.name.lower() in ("_fs_global.main._fs_ltz", "_fs_global.main._fs_tz")
        )
    ):
        marker = (
            "_fs_global.main._fs_ltz"
            if expression.to.this == exp.DataType.Type.TIMESTAMPLTZ
            else "_fs_global.main._fs_tz"
        )
        expression.set("this", expression.this.transform(mark_tz_casts, copy=False))
        expression.set("to", exp.DataType(this=exp.DataType.Type.TIMESTAMPTZ))
        return exp.Anonymous(this=marker, expressions=[expression])
    return expression


def infer_query_tz_types(
    duck_conn: DuckDBPyConnection,
    catalog: Catalog,
    expression: Expr,
) -> list[str | None] | None:
    """Infer TIMESTAMP_LTZ vs TIMESTAMP_TZ per output column of a bound SQL expression.

    Returns a list aligned with the query's output columns (each entry is 'TIMESTAMP_LTZ',
    'TIMESTAMP_TZ', or None), or None if the query cannot be serialized as a logical plan.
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

    table_cache: dict[tuple[str, str, str], dict[str, str]] = {}
    cte_env: dict[int, list[str | None]] = {}

    def lookup_table(cat: str, sch: str, tbl: str) -> dict[str, str]:
        key = (cat, sch, tbl)
        if key not in table_cache:
            table_cache[key] = catalog.lookup_column_types(cat, sch, tbl)
        return table_cache[key]

    def eval_expr(expr: dict[str, Any], slots: list[str | None]) -> str | None:
        if tag := _marker_tag(expr):
            return tag

        ec = expr.get("expression_class")
        et = expr.get("type")

        if ec == "BOUND_REF":
            idx = expr.get("index")
            return slots[idx] if isinstance(idx, int) and 0 <= idx < len(slots) else None

        if et == "OPERATOR_CAST":
            if (expr.get("return_type") or {}).get("id") == TIMESTAMPTZ_DUCKDB:
                child = expr.get("child")
                if child is None:
                    children = expr.get("children") or []
                    child = children[0] if children else None
                return eval_expr(child, slots) if isinstance(child, dict) else None
            return None

        if et == "OPERATOR_COALESCE":
            acc: str | None = None
            for child in expr.get("children") or []:
                acc = _join_tag(acc, eval_expr(child, slots))
            return acc

        if ec == "BOUND_CASE":
            acc = None
            for chk in expr.get("case_checks") or []:
                acc = _join_tag(acc, eval_expr(chk["then_expr"], slots))
            if isinstance(else_expr := expr.get("else_expr"), dict):
                acc = _join_tag(acc, eval_expr(else_expr, slots))
            return acc

        if ec in ("BOUND_FUNCTION", "BOUND_AGGREGATE", "BOUND_WINDOW"):
            if (expr.get("return_type") or {}).get("id") != TIMESTAMPTZ_DUCKDB:
                return None
            qpath = (expr.get("qname") or {}).get("path") or []
            fname = str(qpath[-1]).lower() if qpath else ""
            if fname in _CURRENT_TIME_FUNCS:
                return TIMESTAMP_LTZ
            if ec == "BOUND_WINDOW" or fname in _PRESERVE_FUNCS:
                acc = None
                for child in expr.get("children") or []:
                    acc = _join_tag(acc, eval_expr(child, slots))
                return acc
            return None

        return None

    def eval_op(node: dict[str, Any]) -> list[str | None]:
        op = node.get("type")
        children = node.get("children") or []

        if op == "LOGICAL_GET":
            fd = node.get("function_data") or {}
            cat = str(fd.get("catalog") or "")
            sch = str(fd.get("schema") or "")
            tbl = str(fd.get("table") or "")
            names = node.get("names") or []
            returned_types = node.get("returned_types") or []
            col_idxs = node.get("column_indexes") or []

            is_internal_ltz = _is_internal_ltz_source(cat, sch, tbl)
            col_map = {} if is_internal_ltz else lookup_table(cat, sch, tbl)

            indices = [ci.get("index") for ci in col_idxs] if col_idxs else list(range(len(names)))
            out: list[str | None] = []
            for idx in indices:
                if not isinstance(idx, int) or idx < 0 or idx >= len(names):
                    out.append(None)
                    continue
                is_tz = idx < len(returned_types) and (returned_types[idx] or {}).get("id") == TIMESTAMPTZ_DUCKDB
                if not is_tz:
                    out.append(None)
                elif is_internal_ltz:
                    out.append(TIMESTAMP_LTZ)
                else:
                    out.append(col_map.get(str(names[idx]), TIMESTAMP_TZ))
            return out

        if op in ("LOGICAL_DUMMY_SCAN", "LOGICAL_EMPTY_RESULT"):
            return []

        if op == "LOGICAL_EXPRESSION_GET":
            rows_exprs = node.get("expressions") or []
            if not rows_exprs:
                return []
            out = [None] * len(rows_exprs[0])
            for row in rows_exprs:
                for i, e in enumerate(row):
                    out[i] = _join_tag(out[i], eval_expr(e, []))
            return out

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
            left = eval_op(children[0])
            right = eval_op(children[1])
            return [_join_tag(a, b) for a, b in zip(left, right, strict=True)]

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
                return [*left, None]
            return left + right

        if op == "LOGICAL_MATERIALIZED_CTE":
            cte_slots = eval_op(children[0])
            cte_env[node["table_index"]] = cte_slots
            return eval_op(children[1])

        if op == "LOGICAL_RECURSIVE_CTE":
            base_slots = eval_op(children[0])
            tidx = node["table_index"]
            cte_env[tidx] = base_slots
            rec_slots = eval_op(children[1])
            merged = [_join_tag(a, b) for a, b in zip(base_slots, rec_slots, strict=True)]
            cte_env[tidx] = merged
            return merged

        if op == "LOGICAL_CTE_REF":
            return list(cte_env.get(node["cte_index"], []))

        if children:
            return eval_op(children[0])
        return []

    return eval_op(plan["plans"][0])


def resolve_tz_columns(
    duck_conn: DuckDBPyConnection,
    catalog: Catalog,
    expression: Expr,
    columns: tuple[Column, ...],
) -> tuple[Column, ...]:
    """Refine DuckDB TIMESTAMP_TZ columns to TIMESTAMP_LTZ where inferred from the bound plan."""
    if not any(col.type.kind == TypeKind.TIMESTAMP_TZ for col in columns):
        return columns

    inferred = infer_query_tz_types(duck_conn, catalog, expression)
    if inferred is None or len(inferred) != len(columns):
        return columns

    return tuple(
        replace(col, type=replace(col.type, kind=TypeKind.TIMESTAMP_LTZ))
        if col.type.kind == TypeKind.TIMESTAMP_TZ and tag == TIMESTAMP_LTZ
        else col
        for col, tag in zip(columns, inferred, strict=True)
    )
