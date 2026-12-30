"""Quarantined workaround for DuckDB 2.0.1 lateral SELECT alias macro overload misbinding.

TODO(https://github.com/duckdb/duckdb/issues/30795): remove this module (and the
rewrite_known_temporal_call helper / monomorphic macros in fakesnow.temporal) once
DuckDB resolves lateral SELECT alias types before selecting overloaded typed macros.
"""

from __future__ import annotations

import datetime
from decimal import Decimal
from typing import Any

from duckdb import DuckDBPyConnection
from sqlglot import Expr, exp

import fakesnow.plan_types as plan_types
from fakesnow.backend import ident_logical
from fakesnow.params import ParamBinder, Params
from fakesnow.temporal import (
    cast_str_to_timestamp,
    interval_add_sub_parts,
    is_date_widening_dateadd,
    rewrite_known_temporal_call,
)

_TEMPORAL_DISPATCH_NODES = (
    exp.DateAdd,
    exp.TimeAdd,
    exp.DateDiff,
    exp.DateTrunc,
    exp.TimestampTrunc,
    exp.Add,
    exp.Sub,
)


def _find_temporal_targets(root: Expr) -> list[Expr]:
    return [
        node
        for node in root.find_all(*_TEMPORAL_DISPATCH_NODES)
        if not isinstance(node, (exp.Add, exp.Sub)) or interval_add_sub_parts(node) is not None
    ]


def _collect_bound_case_types(node: Any, prefix: str, out: dict[str, str]) -> None:  # noqa: ANN401
    if isinstance(node, dict):
        if node.get("expression_class") == "BOUND_CASE":
            tag = plan_types.sentinel_tag(node)
            if tag is not None and tag.startswith(prefix):
                out[tag] = str((node.get("return_type") or {}).get("id") or "")
        for val in node.values():
            _collect_bound_case_types(val, prefix, out)
    elif isinstance(node, list):
        for item in node:
            _collect_bound_case_types(item, prefix, out)


def _probe_expr_for_value(val: Any) -> Expr:  # noqa: ANN401
    if val is None:
        return exp.Null()
    if isinstance(val, datetime.datetime):
        dtype = exp.DataType.Type.TIMESTAMPTZ if val.tzinfo is not None else exp.DataType.Type.TIMESTAMP
        return exp.cast(exp.Null(), dtype)
    if isinstance(val, datetime.date):
        return exp.cast(exp.Null(), exp.DataType.Type.DATE)
    if isinstance(val, datetime.time):
        return exp.cast(exp.Null(), exp.DataType.Type.TIME)
    if isinstance(val, str):
        return exp.Literal.string("")
    if isinstance(val, bool):
        return exp.cast(exp.Null(), exp.DataType.Type.BOOLEAN)
    if isinstance(val, int):
        return exp.cast(exp.Null(), exp.DataType.Type.BIGINT)
    if isinstance(val, (float, Decimal)):
        return exp.cast(exp.Null(), exp.DataType.Type.DOUBLE)
    if isinstance(val, bytes):
        return exp.cast(exp.Null(), exp.DataType.Type.VARBINARY)
    return exp.cast(exp.Null(), exp.DataType.Type.VARCHAR)


def _temporal_arg_nodes(node: Expr) -> tuple[Expr, ...]:
    if isinstance(node, exp.DateDiff):
        return (node.this, node.expression)
    if (parts := interval_add_sub_parts(node)) is not None:
        return (parts[0],)
    return (node.this,)


def _references_select_alias(node: Expr) -> bool:
    """Return True if node's temporal args reference a SELECT alias visible from node's position."""
    names = {
        name
        for arg in _temporal_arg_nodes(node)
        for col in arg.find_all(exp.Column)
        if not col.table and (name := ident_logical(col.this)) is not None
    }
    if not names:
        return False

    child: Expr = node
    parent = node.parent
    while parent is not None:
        if isinstance(parent, exp.Select):
            if child.arg_key == "expressions":
                candidates: list[Expr] = []
                for e in parent.expressions:
                    if e is child:
                        break
                    candidates.append(e)
            elif child.arg_key in ("from_", "joins", "laterals", "with_", "group"):
                candidates = []
            else:
                candidates = parent.expressions
            if any(isinstance(e, exp.Alias) and ident_logical(e.args.get("alias")) in names for e in candidates):
                return True
        child = parent
        parent = parent.parent
    return False


def _probe_temporal_types(
    duck_conn: DuckDBPyConnection,
    target_root: Expr,
    params: Params,
    widened_to_ts: set[int],
    node_tags: dict[int, str],
) -> dict[str, str]:
    probe_root = target_root.copy()
    probe_targets = _find_temporal_targets(probe_root)
    binder = ParamBinder(probe_root, params)
    for ph in binder.placeholders:
        ph.replace(_probe_expr_for_value(binder.peek(ph)))

    # Replace bottom-up so nested temporal calls stay wrapped inside outer markers.
    for i in range(len(probe_targets) - 1, -1, -1):
        node = probe_targets[i]
        if i not in node_tags:
            continue
        tag = node_tags[i]
        if isinstance(node, (exp.DateTrunc, exp.TimestampTrunc)):
            replacement: Expr = plan_types.wrap_sentinel(tag, node.this)
        elif (parts := interval_add_sub_parts(node)) is not None:
            arg = parts[0]
            if i in widened_to_ts:
                arg = exp.cast(arg, exp.DataType.Type.TIMESTAMP)
            replacement = plan_types.wrap_sentinel(tag, arg)
        elif isinstance(node, (exp.DateAdd, exp.TimeAdd)):
            arg = cast_str_to_timestamp(node.this)
            if i in widened_to_ts:
                arg = exp.cast(arg, exp.DataType.Type.TIMESTAMP)
            inc_cond = exp.And(
                this=exp.Is(this=node.expression, expression=exp.Null()),
                expression=exp.Boolean(this=False),
            )
            replacement = exp.Case(
                ifs=[exp.If(this=inc_cond, true=exp.Null())],
                default=plan_types.wrap_sentinel(tag, arg),
            )
        else:
            left = plan_types.wrap_sentinel(f"{tag}_a", cast_str_to_timestamp(node.this))
            right = plan_types.wrap_sentinel(f"{tag}_b", cast_str_to_timestamp(node.expression))
            cond = exp.And(
                this=exp.Not(this=exp.Is(this=left, expression=exp.Null())),
                expression=exp.Not(this=exp.Is(this=right, expression=exp.Null())),
            )
            zero = exp.Cast(this=exp.Literal.number(0), to=exp.DataType(this=exp.DataType.Type.BIGINT))
            replacement = exp.Case(ifs=[exp.If(this=cond, true=zero)], default=zero.copy())
        if node is probe_root:
            probe_root = replacement
        else:
            node.replace(replacement)

    plan = plan_types.serialize_plan(duck_conn, probe_root)
    bound_types: dict[str, str] = {}
    if plan is not None:
        _collect_bound_case_types(plan, "__fs_t", bound_types)
    return bound_types


def dispatch_temporal_calls(
    duck_conn: DuckDBPyConnection,
    expression: Expr,
    params: Params = None,
) -> Expr:
    """Dispatch only lateral-alias-referencing temporal calls to monomorphic macros via DuckDB's binder.

    Every other temporal call stays on DuckDB's overloaded macros directly, avoiding probe overhead and
    keeping COPY INTO, GROUP BY, CTAS, and file-backed views off the sentinel path.
    """
    if isinstance(expression, exp.Create) and isinstance(expression.expression, Expr):
        target_root = expression.expression
    elif isinstance(expression, exp.Describe) and isinstance(expression.this, Expr):
        target_root = expression.this
    else:
        target_root = expression
    targets = _find_temporal_targets(target_root)
    alias_indices = [i for i, node in enumerate(targets) if _references_select_alias(node)]
    if not alias_indices:
        return expression

    def _target_key(node: Expr) -> tuple[int, str] | int:
        if node.find(exp.Placeholder) is not None:
            return id(node)
        return (id(node.find_ancestor(exp.Select)), node.sql(dialect="snowflake"))

    # Close gated calls over equivalent parameterless calls in the same SELECT so
    # SELECT / GROUP BY / HAVING / ORDER BY rewrite identically.
    keys = [_target_key(node) for node in targets]
    gated_keys = {keys[i] for i in alias_indices}
    gated = [i for i, k in enumerate(keys) if k in gated_keys]

    tag_by_key: dict[tuple[int, str] | int, str] = {}
    node_tags: dict[int, str] = {}
    for i in gated:
        key = keys[i]
        if key not in tag_by_key:
            tag_by_key[key] = f"__fs_t{len(tag_by_key)}__"
        node_tags[i] = tag_by_key[key]

    bound_types = _probe_temporal_types(duck_conn, target_root, params, set(), node_tags)
    widened = {i for i in gated if is_date_widening_dateadd(targets[i], bound_types.get(node_tags[i]))}
    if widened and len(gated) > 1:
        bound_types = _probe_temporal_types(duck_conn, target_root, params, widened, node_tags)

    for i in reversed(gated):
        node = targets[i]
        tag = node_tags[i]
        if isinstance(node, exp.DateDiff):
            new_node = rewrite_known_temporal_call(node, bound_types.get(f"{tag}_a"), bound_types.get(f"{tag}_b"))
        else:
            new_node = rewrite_known_temporal_call(node, bound_types.get(tag))
        if new_node is not None:
            if node is target_root:
                target_root = new_node
            else:
                node.replace(new_node)

    if target_root is not expression:
        if isinstance(expression, exp.Create):
            expression.set("expression", target_root)
            return expression
        if isinstance(expression, exp.Describe):
            expression.set("this", target_root)
            return expression
    return target_root
