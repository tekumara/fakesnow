"""Pure Snowflake -> DuckDB AST lowering pipeline using explicit type-dispatched passes."""

from __future__ import annotations

from collections.abc import Callable

from sqlglot import Expr, exp

from fakesnow.lowering.expand import (
    alter_table_add_multiple_columns,
    create_table_autoincrement,
    expand_create_table_as,
    expand_statements,
    insert_overwrite,
)
from fakesnow.lowering.functions import (
    NUMERIC_ONLY_AGGS,
    alias_date_trunc_projections,
    alias_in_join,
    create_clone,
    date_trunc_date,
    dateadd_date_cast,
    dateadd_string_literal_timestamp_cast,
    datediff_string_literal_timestamp_cast,
    drop_schema_cascade,
    get_to_number_args,
    haversine,
    hex_string,
    numeric_agg_implicit_cast,
    random,
    regex_replace,
    regex_substr,
    sample,
    sequence_nextval,
    sha256,
    timestamp_offsets,
    to_char_tz_offset,
    to_date,
    to_decimal,
    to_timestamp,
    values_columns,
)
from fakesnow.lowering.semi_structured import (
    LIST_RETURNING_ARGS,
    array_agg,
    array_agg_within_group,
    array_construct_etc,
    array_flatten,
    array_size,
    flatten,
    flatten_value_cast_as_varchar,
    indices_to_json_extract,
    json_extract_cased_as_varchar,
    json_extract_cast_as_varchar,
    json_extract_precedence,
    object_agg,
    object_construct,
    split,
    to_variant,
    trim_cast_varchar,
    try_parse_json,
)
from fakesnow.lowering.types import (
    current_database_schema,
    current_version,
    information_schema_fs,
    lower_data_type,
    upper_case_unquoted_identifiers,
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


def _pass1_anonymous(node: Expr) -> Expr:
    assert isinstance(node, exp.Anonymous)
    name = node.name.upper()
    if name == "TRY_PARSE_JSON":
        return try_parse_json(node)
    if name == "TO_DATE":
        return to_date(node)
    if name == "HAVERSINE":
        return haversine(node)
    if name in ("SHA2_HEX", "SHA2_BINARY"):
        return sha256(node)
    return node


def _pass1_cast(node: Expr) -> Expr:
    node = flatten_value_cast_as_varchar(node)
    if isinstance(node, exp.Cast):
        node = timestamp_offsets(node)
    return node


def _pass2_cast(node: Expr) -> Expr:
    node = json_extract_cast_as_varchar(node)
    if isinstance(node, exp.Cast):
        node = to_timestamp(node)
    return node


def _pass3_dateadd(node: Expr) -> Expr:
    node = dateadd_date_cast(node)
    if isinstance(node, exp.DateAdd):
        node = dateadd_string_literal_timestamp_cast(node)
    return node


# Pass 0: Identifier normalization (must finish across the whole tree before any name inspection).
_PASS0_IDENTIFIERS: DispatchTable = {
    exp.Identifier: upper_case_unquoted_identifiers,
}

# Pass 1: Pre-lowering (runs before json_extract_*, flatten, regex_substr, array_agg, array_construct_etc, data types).
_PASS1_BASE: DispatchTable = {
    exp.CurrentVersion: current_version,
    exp.CurrentDatabase: current_database_schema,
    exp.CurrentSchema: current_database_schema,
    exp.Drop: drop_schema_cascade,
    exp.Create: create_clone,
    exp.Trim: trim_cast_varchar,
    exp.Cast: _pass1_cast,
    exp.WithinGroup: array_agg_within_group,
    exp.StarMap: object_construct,
    exp.Struct: object_construct,
    exp.JSONObject: object_construct,
    exp.ToNumber: to_decimal,
    exp.TimeToStr: to_char_tz_offset,
    exp.Column: sequence_nextval,
    exp.Values: values_columns,
    exp.TableSample: sample,
    exp.HexString: hex_string,
    exp.SHA2: sha256,
    exp.SHA2Digest: sha256,
    exp.ToVariant: to_variant,
    exp.Split: split,
    exp.ArraySize: array_size,
    exp.ObjectAgg: object_agg,
    exp.RegexpReplace: regex_replace,
    exp.Anonymous: _pass1_anonymous,
    exp.Select: alias_date_trunc_projections,
}

# Pass 2: Core lowering (bracket indexing, json casts, flatten, to_timestamp, arrays, data types, date_trunc).
_PASS2_CORE: DispatchTable = {
    exp.Bracket: indices_to_json_extract,
    exp.Cast: _pass2_cast,
    exp.Upper: json_extract_cased_as_varchar,
    exp.Lower: json_extract_cased_as_varchar,
    exp.Lateral: flatten,
    exp.TableFromRows: flatten,
    exp.UnixToTime: to_timestamp,
    exp.Anonymous: to_timestamp,
    exp.ArrayAgg: array_agg,
    exp.Window: array_agg,
    exp.Array: array_construct_etc,
    exp.GenerateSeries: array_construct_etc,
    **dict.fromkeys(LIST_RETURNING_ARGS, array_construct_etc),
    exp.Flatten: array_flatten,
    exp.DataType: lower_data_type,
    exp.Select: random,
    exp.DateTrunc: date_trunc_date,
    exp.TimestampTrunc: date_trunc_date,
}

# Pass 3: Post-lowering (JSON precedence, regex_substr, temporal casts, join aliases, numeric agg casts).
_PASS3_POST: DispatchTable = {
    exp.JSONExtract: json_extract_precedence,
    exp.JSONExtractScalar: json_extract_precedence,
    exp.RegexpExtract: regex_substr,
    exp.DateAdd: _pass3_dateadd,
    exp.DateDiff: datediff_string_literal_timestamp_cast,
    exp.Select: alias_in_join,
    **dict.fromkeys(NUMERIC_ONLY_AGGS, numeric_agg_implicit_cast),
}


def lower_ast(expression: Expr, *, current_schema: str | None = None) -> Expr:
    """Lower a parsed Snowflake AST into a DuckDB-executable AST across 4 type-dispatched passes."""
    pass1: DispatchTable = {
        **_PASS1_BASE,
        exp.Table: lambda node: information_schema_fs(node, current_schema=current_schema),
    }
    expr = _walk_bottom_up(expression, _PASS0_IDENTIFIERS)
    expr = _walk_bottom_up(expr, pass1)
    expr = _walk_bottom_up(expr, _PASS2_CORE)
    return _walk_bottom_up(expr, _PASS3_POST)


__all__ = [
    "alias_in_join",
    "alter_table_add_multiple_columns",
    "array_agg",
    "array_agg_within_group",
    "array_construct_etc",
    "array_flatten",
    "array_size",
    "create_clone",
    "create_table_autoincrement",
    "current_database_schema",
    "current_version",
    "date_trunc_date",
    "dateadd_date_cast",
    "dateadd_string_literal_timestamp_cast",
    "datediff_string_literal_timestamp_cast",
    "drop_schema_cascade",
    "expand_create_table_as",
    "expand_statements",
    "flatten",
    "flatten_value_cast_as_varchar",
    "get_to_number_args",
    "haversine",
    "hex_string",
    "indices_to_json_extract",
    "information_schema_fs",
    "insert_overwrite",
    "json_extract_cased_as_varchar",
    "json_extract_cast_as_varchar",
    "json_extract_precedence",
    "lower_ast",
    "lower_data_type",
    "numeric_agg_implicit_cast",
    "object_agg",
    "object_construct",
    "random",
    "regex_replace",
    "regex_substr",
    "sample",
    "sequence_nextval",
    "sha256",
    "split",
    "timestamp_offsets",
    "to_char_tz_offset",
    "to_date",
    "to_decimal",
    "to_timestamp",
    "to_variant",
    "trim_cast_varchar",
    "try_parse_json",
    "upper_case_unquoted_identifiers",
    "values_columns",
]
