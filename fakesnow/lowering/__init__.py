"""Pure Snowflake -> DuckDB AST lowering pipeline using explicit type-dispatched passes.

Boundary with ``fakesnow.dialect.FakesnowDuckDB.Generator``:
- Transforms belong here when they must run *before* SQL generation: cross-pass
  AST rewrites whose output a later pass inspects, rewrites observed by the
  planner or ``Catalog.prepare()``, transforms requiring session context (e.g.
  ``current_schema``), structural/multi-statement expansions, or rewrites of
  Snowflake-source nodes whose AST type ``DuckDB.Generator`` also synthesizes
  internally as a DuckDB target primitive (e.g. ``exp.Array``/LIST builders,
  ``exp.Cast(..., TIMESTAMP)``, ``exp.DateTrunc``).
- Stateless, local 1-to-1 Snowflake -> DuckDB syntax, type, and leaf-function
  translations without such collisions belong in ``FakesnowDuckDB.Generator``.
"""

from __future__ import annotations

from collections.abc import Callable

from sqlglot import Expr, exp

from fakesnow.lowering.coerce import varchar_operands_to_number
from fakesnow.lowering.expand import (
    alter_table_add_multiple_columns,
    create_clone,
    create_table_autoincrement,
    expand_create_table_as,
    expand_statements,
)
from fakesnow.lowering.names import (
    alias_in_join,
    information_schema_fs,
    upper_case_unquoted_identifiers,
)
from fakesnow.lowering.semi_structured import (
    LIST_RETURNING_ARGS,
    array_construct_etc,
    array_list_operation,
    flatten_value_cast_as_varchar,
    indices_to_json_extract,
    json_extract_cased_as_varchar,
    json_extract_cast_as_varchar,
    trim_cast_varchar,
)
from fakesnow.lowering.temporal import (
    alias_date_trunc_projections,
    date_trunc_date,
    to_date,
    to_timestamp,
)

Handler = Callable[[Expr], Expr]
DispatchTable = dict[type[Expr], Handler]


def _walk_bottom_up(node: Expr, dispatch: DispatchTable) -> Expr:
    """Visit children before parent, applying at most one type-dispatched handler per node."""
    for child in list(node.iter_expressions()):
        arg_key, index = child.arg_key, child.index
        new_child = _walk_bottom_up(child, dispatch)
        if new_child is not child and arg_key:
            node.set(arg_key, new_child, index)
    if handler := dispatch.get(type(node)):
        return handler(node)
    return node


def _pass2_cast(node: Expr) -> Expr:
    node = flatten_value_cast_as_varchar(node)
    if isinstance(node, exp.Cast):
        node = json_extract_cast_as_varchar(node)
    if isinstance(node, exp.Cast):
        node = to_timestamp(node)
    return node


# Pass 0: Identifier normalization (must finish across the whole tree before any name inspection).
_PASS0_IDENTIFIERS: DispatchTable = {
    exp.Identifier: upper_case_unquoted_identifiers,
}

# Pass 1: Pre-lowering (runs before Pass 2 JSON/cast/date_trunc lowering and catalog binding).
_PASS1_BASE: DispatchTable = {
    exp.Create: create_clone,
    exp.Trim: trim_cast_varchar,
    exp.Anonymous: to_date,
    exp.Select: alias_date_trunc_projections,
}

# Pass 2: Core lowering (bracket indexing, flatten value & json casts, to_timestamp, arrays, date_trunc, joins).
_PASS2_CORE: DispatchTable = {
    exp.Bracket: indices_to_json_extract,
    exp.Cast: _pass2_cast,
    exp.Upper: json_extract_cased_as_varchar,
    exp.Lower: json_extract_cased_as_varchar,
    exp.UnixToTime: to_timestamp,
    exp.Anonymous: to_timestamp,
    exp.Array: array_construct_etc,
    exp.GenerateSeries: array_construct_etc,
    **dict.fromkeys(LIST_RETURNING_ARGS, array_construct_etc),
    exp.ArrayDistinct: array_list_operation,
    exp.ArraySort: array_list_operation,
    exp.ArrayToString: array_list_operation,
    exp.DateTrunc: date_trunc_date,
    exp.TimestampTrunc: date_trunc_date,
    exp.Select: alias_in_join,
    **dict.fromkeys(
        (exp.Add, exp.Sub, exp.Mul, exp.Div, exp.Mod, exp.Coalesce),
        varchar_operands_to_number,
    ),
}


def lower_ast(expression: Expr, *, current_schema: str | None = None) -> Expr:
    """Lower a parsed Snowflake AST into a DuckDB-executable AST across 3 type-dispatched passes."""
    pass1: DispatchTable = {
        **_PASS1_BASE,
        exp.Table: lambda node: information_schema_fs(node, current_schema=current_schema),
    }
    expr = _walk_bottom_up(expression, _PASS0_IDENTIFIERS)
    expr = _walk_bottom_up(expr, pass1)
    return _walk_bottom_up(expr, _PASS2_CORE)


__all__ = [
    "alias_in_join",
    "alter_table_add_multiple_columns",
    "create_clone",
    "create_table_autoincrement",
    "date_trunc_date",
    "expand_create_table_as",
    "expand_statements",
    "indices_to_json_extract",
    "information_schema_fs",
    "json_extract_cased_as_varchar",
    "json_extract_cast_as_varchar",
    "lower_ast",
    "to_date",
    "to_timestamp",
    "trim_cast_varchar",
    "upper_case_unquoted_identifiers",
    "varchar_operands_to_number",
]
