"""Snowflake wire format codecs: bindings, rowtype metadata, Arrow IPC, and JSON rows."""

from __future__ import annotations

import binascii
import datetime
import json
import math
from collections.abc import Iterable, Sequence
from datetime import date, time, timezone
from decimal import ROUND_FLOOR, Decimal
from typing import Any, TypedDict, cast

import pyarrow as pa
import pyarrow.compute as pc
from snowflake.connector.constants import FIELD_ID_TO_NAME
from snowflake.connector.cursor import ResultMetadata

from fakesnow.types import DEFAULT_TIME_SCALE, TEMPORAL_KINDS, UNITS_PER_SECOND, Column, TypeKind

_TYPE_CODE_BY_NAME = {name.lower(): code for code, name in FIELD_ID_TO_NAME.items()}


class ColumnInfo(TypedDict):
    """Snowflake connector wire rowtype entry."""

    name: str
    database: str
    schema: str
    table: str
    nullable: bool
    type: str
    byteLength: int | None
    length: int | None
    scale: int | None
    precision: int | None
    collation: str | None


def columns_to_connector_rowtype(columns: Iterable[Column]) -> list[ColumnInfo]:
    """Project canonical Columns into Snowflake connector wire rowtype dicts."""
    return [
        {
            "name": col.name,
            "database": "",
            "schema": "",
            "table": "",
            "nullable": True,
            "type": col.type.kind.value,
            "byteLength": col.type.byte_length,
            "length": col.type.length,
            "scale": col.type.scale,
            "precision": col.type.precision,
            "collation": None,
        }
        for col in columns
    ]


def columns_to_sql_api_rowtype(columns: Iterable[Column]) -> list[dict[str, Any]]:
    """Project canonical Columns into Snowflake SQL API v2 rowType dicts."""
    result: list[dict[str, Any]] = []
    for col in columns:
        entry: dict[str, Any] = {
            "name": col.name,
            "type": col.type.kind.value,
            "nullable": True,
        }
        if col.type.length is not None:
            entry["length"] = col.type.length
        if col.type.precision is not None:
            entry["precision"] = col.type.precision
        if col.type.scale is not None:
            entry["scale"] = col.type.scale
        result.append(entry)
    return result


def columns_to_result_metadata(columns: Iterable[Column]) -> list[ResultMetadata]:
    """Project canonical Columns into snowflake-connector-python ResultMetadata."""
    return [
        ResultMetadata(
            col.name,
            _TYPE_CODE_BY_NAME[col.type.kind.value],
            col.type.length if col.type.kind == TypeKind.TEXT else None,
            col.type.length,
            col.type.precision,
            col.type.scale,
            True,
        )
        for col in columns
    ]


def to_sf_schema(schema: pa.Schema, columns: Sequence[Column]) -> pa.Schema:
    """Attach Snowflake Arrow field types and metadata expected by Snowflake connectors."""
    assert len(schema) == len(columns), f"schema and columns must be same length but {len(schema)=} {len(columns)=}"

    def sf_field(field: pa.Field, col: Column) -> pa.Field:
        if pa.types.is_uint64(field.type):
            field = field.with_type(pa.int64())

        return field.with_metadata(
            {
                "logicalType": col.type.kind.value.upper(),
                "precision": str(38 if col.type.precision is None else col.type.precision),
                "scale": str(col.type.scale or 0),
                "charLength": str(col.type.length or 0),
            }
        )

    return pa.schema([sf_field(schema.field(i), col) for i, col in enumerate(columns)])


def to_arrow_ipc(table: pa.Table) -> pa.Buffer:
    """Serialize a PyArrow table to Arrow IPC stream bytes."""
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue()


def to_sf_arrow(table: pa.Table, columns: Sequence[Column]) -> pa.Table:
    """Convert a DuckDB-materialized PyArrow table to Snowflake Arrow wire layout."""

    def to_sf_col(arrow_col: pa.ChunkedArray, col: Column) -> pa.Array | pa.ChunkedArray:
        if pa.types.is_timestamp(arrow_col.type):
            return timestamp_to_sf_struct(
                arrow_col,
                include_tz=col.type.kind == TypeKind.TIMESTAMP_TZ,
                scale=col.type.scale,
            )
        if pa.types.is_time(arrow_col.type):
            assert isinstance(arrow_col.type, (pa.Time32Type, pa.Time64Type))
            src = UNITS_PER_SECOND[arrow_col.type.unit]
            dst = 10 ** (DEFAULT_TIME_SCALE if col.type.scale is None else col.type.scale)
            as_int64 = arrow_col.cast(pa.int64())
            if dst > src:
                return cast(pa.ChunkedArray, pc.multiply(as_int64, dst // src))
            return cast(pa.ChunkedArray, pc.divide(as_int64, src // dst)) if dst < src else as_int64
        if pa.types.is_null(arrow_col.type):
            return arrow_col.cast(pa.string())
        return arrow_col

    arrays = [to_sf_col(arrow_col, col) for arrow_col, col in zip(table.columns, columns, strict=True)]
    schema = pa.schema([field.with_type(array.type) for field, array in zip(table.schema, arrays, strict=True)])
    return pa.Table.from_arrays(arrays, schema=to_sf_schema(schema, columns))


def timestamp_to_sf_struct(
    ts: pa.Array | pa.ChunkedArray,
    *,
    include_tz: bool,
    scale: int | None = None,
) -> pa.Array:
    """Convert a PyArrow timestamp array to Snowflake's {epoch, fraction[, timezone]} struct."""
    if isinstance(ts, pa.ChunkedArray):
        ts = ts.combine_chunks()

    if not isinstance(ts.type, pa.TimestampType):
        raise ValueError(f"Expected TimestampArray, got {type(ts)}")

    units_per_second = UNITS_PER_SECOND[ts.type.unit]

    # Round down to seconds (towards -infinity so pre-1970 fractions remain non-negative).
    tsa_floored = cast(pa.Array, pc.floor_temporal(ts, unit="second"))
    floored_int = tsa_floored.cast(pa.int64())
    epoch = pc.divide(floored_int, units_per_second)

    # Calculate fractional part as exact nanoseconds, floored to declared column scale.
    rem = cast(pa.Array, pc.subtract(ts.cast(pa.int64()), floored_int))
    fraction = cast(pa.Array, pc.multiply(rem, 1_000_000_000 // units_per_second)).cast(pa.int32())
    if scale is not None and 0 <= scale < DEFAULT_TIME_SCALE:
        step = 10 ** (DEFAULT_TIME_SCALE - scale)
        fraction = cast(pa.Array, pc.multiply(pc.divide(fraction, step), step)).cast(pa.int32())
    mask = ts.is_null()

    arrays: list[Any] = [epoch, fraction]
    fields = [
        pa.field("epoch", nullable=False, type=pa.int64()),
        pa.field("fraction", nullable=False, type=pa.int32()),
    ]
    if include_tz:
        assert ts.type.tz == "UTC", f"Timezone {ts.type.tz} not yet supported"
        arrays.append(pa.array([1440] * len(ts), type=pa.int32()))
        fields.append(pa.field("timezone", nullable=False, type=pa.int32()))

    return pa.StructArray.from_arrays(arrays=arrays, fields=fields, mask=mask)


def to_json_rows(
    table: pa.Table,
    columns: Sequence[Column],
    nullable: bool = True,
    *,
    bool_as_int: bool = False,
) -> list[list[str | None]]:
    """Format rows as Snowflake's JSON result format (every non-null cell as a string)."""
    py_columns = [column.to_pylist() for column in table.columns]
    result: list[list[str | None]] = []
    for index in range(table.num_rows):
        row: list[str | None] = []
        for arrow_col, values, col in zip(table.columns, py_columns, columns, strict=True):
            value = values[index]
            kind = col.type.kind
            if value is None:
                row.append(None if nullable else "null")
            elif kind == TypeKind.BOOLEAN:
                row.append(("1" if value else "0") if bool_as_int else str(value).lower())
            elif kind == TypeKind.BINARY:
                row.append(value.hex().upper())
            elif kind == TypeKind.DATE:
                row.append(str((value - date(1970, 1, 1)).days))
            elif kind in TEMPORAL_KINDS:
                scalar: Any = arrow_col[index]
                scale = DEFAULT_TIME_SCALE if col.type.scale is None else col.type.scale
                seconds = Decimal(scalar.value) / UNITS_PER_SECOND[scalar.type.unit]
                formatted = format(seconds.quantize(Decimal(10) ** -scale, rounding=ROUND_FLOOR), "f")
                row.append(f"{formatted} 1440" if kind == TypeKind.TIMESTAMP_TZ else formatted)
            elif kind in {TypeKind.VARIANT, TypeKind.OBJECT, TypeKind.ARRAY}:
                row.append(json.dumps(json.loads(value), indent=2, ensure_ascii=False))
            elif kind == TypeKind.REAL and math.isnan(value):
                row.append("NaN")
            else:
                row.append(str(value))
        result.append(row)
    return result


def from_binding(
    binding: dict[str, Any],
) -> int | float | Decimal | bytes | bool | date | time | datetime.datetime | str | None:
    """Convert a Snowflake wire parameter binding dict into a typed Python value."""
    type_ = binding["type"]
    value = binding["value"]
    if value is None:
        return None
    if type_ == "FIXED":
        return Decimal(value) if any(c in value for c in ".eE") else int(value)
    if type_ == "REAL":
        return float(value)
    if type_ == "BINARY":
        return binascii.unhexlify(value)
    if type_ == "BOOLEAN":
        return value.lower() == "true"
    if type_ == "DATE":
        return datetime.datetime.fromtimestamp(int(value) / 1000, datetime.UTC).date()
    if type_ == "TIME":
        return _from_datetime(value).time()
    if type_ in ("TIMESTAMP_NTZ", "TIMESTAMP_LTZ"):
        return _from_datetime(value)
    if type_ == "TIMESTAMP_TZ":
        return _from_datetime_tz(value)
    return value


def _from_datetime(s: str) -> datetime.datetime:
    microseconds = int(s) / 1000
    return datetime.datetime.fromtimestamp(microseconds / 1_000_000, datetime.UTC).replace(
        microsecond=int(microseconds % 1_000_000)
    )


def _from_datetime_tz(s: str) -> datetime.datetime:
    """Convert a TIMESTAMP_TZ binding: '<epoch nanoseconds> <utc offset in minutes + 1440>'."""
    nanoseconds, _, offset_minutes = s.partition(" ")
    at = _from_datetime(nanoseconds)
    if not offset_minutes:
        return at
    return at.astimezone(timezone(datetime.timedelta(minutes=int(offset_minutes) - 1440)))
