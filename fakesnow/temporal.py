"""DuckDB temporal representation, arithmetic lowering, and macros.

Single owner for how Snowflake TIME(s) / TIMESTAMP_*(s) map onto DuckDB TIME_NS / TIMESTAMP /
TIMESTAMPTZ and how DATEADD / DATEDIFF / DATE_TRUNC / TIME_FROM_PARTS lower to DuckDB SQL.
"""

from __future__ import annotations

import datetime

import snowflake.connector.errors
from sqlglot import Expr, exp
from sqlglot.dialects.duckdb import DuckDB

from fakesnow.types import DEFAULT_TIME_SCALE

DATEADD_DATE_UNITS = frozenset({"DAY", "WEEK", "MONTH", "QUARTER", "YEAR"})
NANOSECOND_UNITS = frozenset({"NANOSECOND", "NANOSECONDS", "NS", "NSEC", "NSECS", "NSECOND", "NSECONDS"})
_TEMPORAL_UNIT_ALIASES: dict[str, str] = {"WEEKS": "WEEK", "WKS": "WEEK"}

TS_FLOOR_TYPES = frozenset({exp.DataType.Type.TIMESTAMP, exp.DataType.Type.TIMESTAMPNTZ, exp.DataType.Type.DATETIME})
TIMESTAMP_WITH_OFFSET_TYPES = (exp.DataType.Type.TIMESTAMPTZ, exp.DataType.Type.TIMESTAMPLTZ)
DATETIME_DATA_TYPES = TS_FLOOR_TYPES | {exp.DataType.Type.TIME, *TIMESTAMP_WITH_OFFSET_TYPES}

_DUCKDB_DATEDIFF = DuckDB.Generator.TRANSFORMS[exp.DateDiff]
_DIRECT_META_KEY = "_fs_direct"

# Temporal DuckDB SQL macros registered in _fs_global.main on instance startup.
TEMPORAL_MACROS_SQL = """
CREATE OR REPLACE MACRO _fs_global.main._fs_date_trunc(part, input DATE) AS CAST(date_trunc(part, input) AS DATE),
    (part, input) AS date_trunc(part, input);

CREATE OR REPLACE MACRO _fs_global.main._fs_date_add(input TIME_NS, iv) AS
    CAST(make_timestamp_ns(epoch_ns(input)) + iv AS TIME_NS),
    (input, iv) AS input + iv;

CREATE OR REPLACE MACRO _fs_global.main._fs_date_add_d(input DATE, iv) AS CAST(input + iv AS DATE),
    (input, iv) AS input + iv;

-- DuckDB TIMESTAMP is 64-bit microsecond (covering Snowflake's 0001..9999 date range; TIMESTAMP_NS
-- overflows outside 1677..2262), so sub-microsecond nanosecond ops stay microsecond-granular on TIMESTAMP.
CREATE OR REPLACE MACRO _fs_global.main._fs_date_add_ns(input TIME_NS, n) AS
    CAST(make_timestamp_ns(epoch_ns(input) + (CAST(n AS BIGINT) % 86400000000000)) AS TIME_NS),
    (input, n) AS input + to_microseconds(CAST(n AS BIGINT) // 1000);

CREATE OR REPLACE MACRO _fs_global.main._fs_time_diff(part, a, b) AS
    date_diff(part, make_timestamp_ns(epoch_ns(CAST(a AS TIME_NS))), make_timestamp_ns(epoch_ns(CAST(b AS TIME_NS))));

CREATE OR REPLACE MACRO _fs_global.main._fs_date_diff(part, a TIME_NS, b TIME_NS) AS
    _fs_global.main._fs_time_diff(part, a, b),
    (part, a, b) AS date_diff(part, a, b);

CREATE OR REPLACE MACRO _fs_global.main._fs_date_diff_ns(a TIME_NS, b TIME_NS) AS
    epoch_ns(b) - epoch_ns(a),
    (a, b) AS date_diff('microsecond', a, b) * 1000;

-- TODO(https://github.com/duckdb/duckdb/issues/30795): monomorphic helpers used only by lateral_temporal.py.
CREATE OR REPLACE MACRO _fs_global.main._fs_date_trunc_date(part, input) AS CAST(date_trunc(part, input) AS DATE);

CREATE OR REPLACE MACRO _fs_global.main._fs_time_add(input, iv) AS
    CAST(make_timestamp_ns(epoch_ns(input)) + iv AS TIME_NS);

CREATE OR REPLACE MACRO _fs_global.main._fs_time_add_ns(input, n) AS
    CAST(make_timestamp_ns(epoch_ns(input) + (CAST(n AS BIGINT) % 86400000000000)) AS TIME_NS);

CREATE OR REPLACE MACRO _fs_global.main._fs_time_diff_ns(a, b) AS
    epoch_ns(CAST(b AS TIME_NS)) - epoch_ns(CAST(a AS TIME_NS));

CREATE OR REPLACE MACRO _fs_global.main._fs_round_inc(n VARCHAR) AS
    CAST(ROUND(CAST(n AS DECIMAL(38, 18))) AS BIGINT),
    (n) AS CAST(ROUND(n) AS BIGINT);

CREATE OR REPLACE MACRO _fs_global.main._fs_to_timestamp(val, scale) AS (
    CASE
        WHEN try_cast(val AS BIGINT) IS NOT NULL
            THEN
                CASE
                    WHEN scale = 0 THEN cast(to_timestamp(val::BIGINT) as TIMESTAMP)
                    WHEN scale = 3 THEN cast(to_timestamp(val::BIGINT / 1000) as TIMESTAMP)
                    WHEN scale = 6 THEN cast(to_timestamp(val::BIGINT / 1000000) as TIMESTAMP)
                    WHEN scale = 9 THEN cast(to_timestamp(val::BIGINT / 1000000000) as TIMESTAMP)
                    ELSE NULL
                END
        ELSE CAST(val AS TIMESTAMP)
    END
);

CREATE OR REPLACE MACRO _fs_global.main._fs_convert_timezone(zone, ts) AS (
    CASE
        WHEN timezone(zone, CAST(ts AS TIMESTAMPTZ)) IS NOT NULL
            THEN CAST(ts AS TIMESTAMPTZ)
    END
);

CREATE OR REPLACE MACRO _fs_global.main._fs_epoch_to_timestamptz(n) AS (
    CASE
        WHEN n > -31536000000 AND n < 31536000000 THEN to_timestamp(n)
        WHEN n > -31536000000000 AND n < 31536000000000
            THEN to_timestamp(n // 1000) + to_microseconds((n % 1000) * 1000)
        WHEN n > -31536000000000000 AND n < 31536000000000000
            THEN to_timestamp(n // 1000000) + to_microseconds(n % 1000000)
        ELSE to_timestamp(n // 1000000000) + to_microseconds((n % 1000000000) // 1000)
    END
);

CREATE OR REPLACE MACRO _fs_global.main._fs_str_to_timestamptz(val) AS (
    CASE
        WHEN regexp_matches(trim(val), '^[+-]?[0-9]+$')
            THEN _fs_global.main._fs_epoch_to_timestamptz(CAST(trim(val) AS BIGINT))
        ELSE CAST(val AS TIMESTAMPTZ)
    END
);

CREATE OR REPLACE MACRO _fs_global.main._fs_to_timestamptz(val JSON, scale) AS (
    CASE
        WHEN json_type(val) = 'VARCHAR' THEN _fs_global.main._fs_str_to_timestamptz(val->>'$')
        WHEN json_type(val) IN ('UBIGINT', 'BIGINT', 'DOUBLE')
            THEN to_timestamp(CAST(val AS DOUBLE) / power(10, scale))
        WHEN json_type(val) = 'NULL' THEN NULL::TIMESTAMPTZ
        ELSE CAST(val::VARCHAR AS TIMESTAMPTZ)
    END
),
(val VARCHAR, scale) AS (
    _fs_global.main._fs_str_to_timestamptz(val)
),
(val, scale) AS (
    CASE
        WHEN try_cast(val AS DOUBLE) IS NOT NULL
            THEN to_timestamp(val::DOUBLE / power(10, scale))
        ELSE CAST(val AS TIMESTAMPTZ)
    END
);

CREATE OR REPLACE MACRO _fs_global.main._fs_try_to_timestamptz(val) AS (
    CASE
        WHEN regexp_matches(trim(val::VARCHAR), '^[+-]?[0-9]+$')
            THEN _fs_global.main._fs_epoch_to_timestamptz(try_cast(trim(val::VARCHAR) AS BIGINT))
        ELSE COALESCE(
            TRY_CAST(val AS TIMESTAMPTZ),
            TRY_CAST(regexp_replace(val::VARCHAR, ' ([+-]\\d\\d:\\d\\d)$', '\\1') AS TIMESTAMPTZ)
        )
    END
);

CREATE OR REPLACE MACRO _fs_global.main._fs_tz_offset(ts, zone, sep) AS (
    SELECT CASE
        WHEN m = 0 THEN 'Z'
        ELSE printf('%s%02d%s%02d', CASE WHEN m < 0 THEN '-' ELSE '+' END, abs(m) // 60, sep, abs(m) % 60)
    END
    FROM (SELECT date_diff('minute', timezone('UTC', ts), timezone(zone, ts)) AS m)
);
"""


def dtype_param_int(dtype: exp.DataType) -> int | None:
    """Return the integer length/scale parameter of a DataType node, or None if omitted."""
    if (
        (param := dtype.find(exp.DataTypeParam))
        and isinstance(param.this, exp.Literal)
        and param.this.is_int
        and isinstance(param.this.this, str)
        and param.this.this.isdigit()
    ):
        return int(param.this.this)
    return None


def temporal_scale_param(dtype: exp.DataType) -> int | None:
    """Return validated temporal precision (0..9) from a DataType node, raising errno 1815 if invalid."""
    if not dtype.expressions:
        return None
    scale = dtype_param_int(dtype) if len(dtype.expressions) == 1 else None
    if scale is None or scale > DEFAULT_TIME_SCALE:
        raw = ", ".join(e.sql(dialect="snowflake") for e in dtype.expressions)
        raise snowflake.connector.errors.ProgrammingError(
            msg=(
                f"SQL compilation error:\nInvalid precision [{raw}] for type {dtype.this.value}. "
                f"Must be between 0 and {DEFAULT_TIME_SCALE}."
            ),
            errno=1815,
            sqlstate="42601",
        )
    return scale


def temporal_unit_name(expression: Expr) -> str:
    """Extract a canonical temporal unit name from Var, Literal, or Snowflake $$RawString$$ units ('' otherwise)."""
    unit = expression.args.get("unit")
    if not isinstance(unit, (exp.Var, exp.Literal, exp.RawString)):
        return ""
    raw = unit.name.upper()
    return _TEMPORAL_UNIT_ALIASES.get(raw, raw)


def cast_str_to_timestamp(node: Expr) -> Expr:
    if isinstance(node, exp.Literal) and node.is_string:
        if ":" in node.this and not any(c in node.this for c in "Zz+-"):
            try:
                datetime.time.fromisoformat(node.this)
                return exp.cast(node.copy(), exp.DataType.Type.TIME)
            except ValueError:
                pass
        return exp.cast(node.copy(), exp.DataType.Type.TIMESTAMP)
    return node


def _is_int_literal(inc: Expr) -> bool:
    inner = inc.this if isinstance(inc, exp.Neg) else inc
    return isinstance(inner, exp.Literal) and inner.is_int


def round_float_increment(inc: Expr) -> Expr:
    """Round DATEADD increments to BIGINT to match Snowflake (DuckDB INTERVAL truncates)."""
    if isinstance(inc, exp.Null) or _is_int_literal(inc) or inc.is_type(*exp.DataType.INTEGER_TYPES):
        return inc.copy()
    return exp.Anonymous(this="_fs_global.main._fs_round_inc", expressions=[inc.copy()])


def interval_add_sub_parts(node: Expr) -> tuple[Expr, Expr, bool] | None:
    """Return (target, interval_expr, is_sub) for an Add/Sub expression with an Interval operand, or None."""
    if isinstance(node, exp.Add):
        if isinstance(node.expression, exp.Interval):
            return node.this, node.expression, False
        if isinstance(node.this, exp.Interval):
            return node.expression, node.this, False
    elif isinstance(node, exp.Sub) and isinstance(node.expression, exp.Interval):
        return node.this, node.expression, True
    return None


def _signed_interval(iv: Expr, *, is_sub: bool) -> Expr:
    return exp.Neg(this=exp.Paren(this=iv.copy())) if is_sub else iv.copy()


def interval_add_sub_sql(gen: DuckDB.Generator, expression: exp.Add | exp.Sub) -> str | None:
    """Route infix +/- INTERVAL through _fs_date_add so TIME_NS works alongside DATE/TIMESTAMP."""
    if expression.meta.get(_DIRECT_META_KEY) or (parts := interval_add_sub_parts(expression)) is None:
        return None
    target, iv, is_sub = parts
    return gen.func("_fs_global.main._fs_date_add", target, _signed_interval(iv, is_sub=is_sub))


def _maybe_paren(sql: str, expression: Expr) -> str:
    if not expression.same_parent and isinstance(expression.parent, (exp.Binary, exp.Unary)):
        return f"({sql})"
    return sql


def dateadd_sql(gen: DuckDB.Generator, expression: exp.DateAdd | exp.TimeAdd) -> str:
    unit_name = temporal_unit_name(expression)
    target = cast_str_to_timestamp(expression.this)
    direct = bool(expression.meta.get(_DIRECT_META_KEY))
    inc = round_float_increment(expression.expression)
    if unit_name in NANOSECOND_UNITS:
        if direct:
            return _maybe_paren(
                f"{gen.sql(target)} + TO_MICROSECONDS(CAST({gen.sql(inc)} AS BIGINT) // 1000)",
                expression,
            )
        return gen.func("_fs_global.main._fs_date_add_ns", target, inc)
    interval = (
        inc
        if isinstance(inc, exp.Interval)
        else exp.Interval(this=inc, unit=exp.var(unit_name) if unit_name else expression.args.get("unit"))
    )
    if direct or (
        isinstance(target, exp.Cast)
        and target.to.this in (exp.DataType.Type.DATE, exp.DataType.Type.TIMESTAMP)
        and isinstance(expression, exp.DateAdd)
    ):
        sql = f"{gen.sql(target)} + {gen.sql(interval)}"
        if (
            unit_name in DATEADD_DATE_UNITS
            and isinstance(target, exp.Cast)
            and target.to.this == exp.DataType.Type.DATE
        ):
            return f"CAST({sql} AS DATE)"
        return _maybe_paren(sql, expression)
    fn = (
        "_fs_global.main._fs_date_add_d"
        if unit_name in DATEADD_DATE_UNITS and not isinstance(target, exp.Null)
        else "_fs_global.main._fs_date_add"
    )
    return gen.func(fn, target, interval)


def datediff_sql(gen: DuckDB.Generator, expression: exp.DateDiff) -> str:
    this, expr = cast_str_to_timestamp(expression.this), cast_str_to_timestamp(expression.expression)
    unit_name = temporal_unit_name(expression)
    direct = bool(expression.meta.get(_DIRECT_META_KEY)) or unit_name in DATEADD_DATE_UNITS
    if unit_name in NANOSECOND_UNITS:
        if direct:
            return _maybe_paren(f"DATE_DIFF('microsecond', {gen.sql(expr)}, {gen.sql(this)}) * 1000", expression)
        return gen.func("_fs_global.main._fs_date_diff_ns", expr, this)
    raw_unit = expression.args.get("unit")
    needs_unit = bool(unit_name) and not (isinstance(raw_unit, exp.Var) and raw_unit.name.upper() == unit_name)
    if this is not expression.this or expr is not expression.expression or needs_unit:
        expression = expression.copy()
        expression.set("this", this)
        expression.set("expression", expr)
        if needs_unit:
            expression.set("unit", exp.var(unit_name))
    sql = _DUCKDB_DATEDIFF(gen, expression)
    if not direct and sql.startswith("DATE_DIFF("):
        return f"_FS_GLOBAL.MAIN._FS_DATE_DIFF({sql.removeprefix('DATE_DIFF(')}"
    return sql


def datetrunc_sql(gen: DuckDB.Generator, expression: exp.DateTrunc | exp.TimestampTrunc) -> str:
    if isinstance(expression.this, exp.Null):
        return gen.sql(expression.this)
    unit_name = temporal_unit_name(expression)
    unit_arg: Expr = exp.Literal.string(unit_name) if unit_name else expression.args["unit"]
    return gen.func("_fs_global.main._fs_date_trunc", unit_arg, expression.this)


def timefromparts_sql(gen: DuckDB.Generator, expression: exp.TimeFromParts) -> str:
    parts = [
        f"(CAST({gen.sql(expression, 'hour')} AS BIGINT) % 24) * 3600000000000",
        f"(CAST({gen.sql(expression, 'min')} AS BIGINT) % 1440) * 60000000000",
        f"(CAST({gen.sql(expression, 'sec')} AS BIGINT) % 86400) * 1000000000",
    ]
    if expression.args.get("nano") is not None:
        parts.append(f"(CAST({gen.sql(expression, 'nano')} AS BIGINT) % 86400000000000)")
    return f"CAST(MAKE_TIMESTAMP_NS({' + '.join(parts)}) AS TIME_NS)"


# --- Known-type lowering for lateral_temporal.py (duckdb/duckdb#30795) ---


def is_date_widening_dateadd(node: Expr, target_type: str | None) -> bool:
    """Return True if a DATEADD/TIMEADD or +/- INTERVAL widens a DATE operand to TIMESTAMP."""
    if target_type != "DATE":
        return False
    if interval_add_sub_parts(node) is not None:
        return True
    return isinstance(node, (exp.DateAdd, exp.TimeAdd)) and temporal_unit_name(node) not in DATEADD_DATE_UNITS


def rewrite_known_temporal_call(
    node: Expr,
    left_type: str | None,
    right_type: str | None = None,
) -> Expr | None:
    """Rewrite a temporal call with statically known DuckDB operand type(s) to avoid overloaded macros."""
    unit_name = temporal_unit_name(node)
    if isinstance(node, (exp.DateTrunc, exp.TimestampTrunc)):
        arg = node.this
        unit_arg: Expr = exp.Literal.string(unit_name) if unit_name else node.args["unit"]
        if isinstance(arg, exp.Null) or left_type == "NULL":
            return exp.Null()
        if left_type == "DATE":
            return exp.Anonymous(this="_fs_global.main._fs_date_trunc_date", expressions=[unit_arg, arg])
        return exp.Anonymous(this="date_trunc", expressions=[unit_arg, arg])

    if isinstance(node, (exp.DateAdd, exp.TimeAdd)):
        if isinstance(node.this, exp.Null) or left_type == "NULL":
            return exp.Null()
        if left_type == "TIME_NS":
            if unit_name in DATEADD_DATE_UNITS:
                node.meta[_DIRECT_META_KEY] = True
                return None
            if unit_name in NANOSECOND_UNITS:
                return exp.Anonymous(
                    this="_fs_global.main._fs_time_add_ns",
                    expressions=[node.this, round_float_increment(node.expression)],
                )
            return exp.Anonymous(
                this="_fs_global.main._fs_time_add",
                expressions=[
                    node.this,
                    exp.Interval(
                        this=round_float_increment(node.expression),
                        unit=exp.var(unit_name) if unit_name else node.args.get("unit"),
                    ),
                ],
            )
        if (
            left_type == "DATE"
            and unit_name in DATEADD_DATE_UNITS
            and not (isinstance(node.this, exp.Cast) and node.this.to.this == exp.DataType.Type.DATE)
        ):
            inner = node.copy()
            inner.meta[_DIRECT_META_KEY] = True
            return exp.Cast(
                this=inner,
                to=exp.DataType(this=exp.DataType.Type.DATE, nested=False, prefix=False),
            )
        node.meta[_DIRECT_META_KEY] = True
        return None

    if isinstance(node, exp.DateDiff):
        if (
            unit_name not in DATEADD_DATE_UNITS
            and "TIME_NS" in (left_type, right_type)
            and {left_type, right_type} <= {"TIME_NS", "TIME", "NULL"}
        ):
            lhs, rhs = cast_str_to_timestamp(node.expression), cast_str_to_timestamp(node.this)
            if unit_name in NANOSECOND_UNITS:
                return exp.Anonymous(this="_fs_global.main._fs_time_diff_ns", expressions=[lhs, rhs])
            return exp.Anonymous(
                this="_fs_global.main._fs_time_diff",
                expressions=[exp.Literal.string(unit_name) if unit_name else node.args["unit"], lhs, rhs],
            )
        node.meta[_DIRECT_META_KEY] = True
        return None

    if (parts := interval_add_sub_parts(node)) is not None:
        target, iv, is_sub = parts
        if isinstance(target, exp.Null) or left_type == "NULL":
            return exp.Null()
        if left_type == "TIME_NS":
            return exp.Anonymous(
                this="_fs_global.main._fs_time_add",
                expressions=[target, _signed_interval(iv, is_sub=is_sub)],
            )
        node.meta[_DIRECT_META_KEY] = True
        return None

    return None
