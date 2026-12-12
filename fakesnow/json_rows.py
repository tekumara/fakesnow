from __future__ import annotations

import json
import math
from datetime import date
from decimal import Decimal
from typing import Any

import pyarrow as pa

from fakesnow.rowtype import ColumnInfo

_UNITS_PER_SECOND = {"s": 1, "ms": 1_000, "us": 1_000_000, "ns": 1_000_000_000}


def to_json_rows(
    table: pa.Table, rowtype: list[ColumnInfo], nullable: bool = True, *, bool_as_int: bool = False
) -> list[list[str | None]]:
    """Format rows as Snowflake's JSON result format, ie: every value as a string."""
    columns = [column.to_pylist() for column in table.columns]
    result: list[list[str | None]] = []
    for index in range(table.num_rows):
        row: list[str | None] = []
        for column, values, info in zip(table.columns, columns, rowtype, strict=True):
            value = values[index]
            if value is None:
                row.append(None if nullable else "null")
            elif info["type"] == "boolean":
                row.append(("1" if value else "0") if bool_as_int else str(value).lower())
            elif info["type"] == "binary":
                row.append(value.hex().upper())
            elif info["type"] == "date":
                row.append(str((value - date(1970, 1, 1)).days))
            elif info["type"] in {"time", "timestamp_ntz", "timestamp_ltz", "timestamp_tz"}:
                scalar: Any = column[index]
                seconds = Decimal(scalar.value) / _UNITS_PER_SECOND[scalar.type.unit]
                formatted = f"{seconds:.9f}"
                row.append(f"{formatted} 1440" if info["type"] == "timestamp_tz" else formatted)
            elif info["type"] in {"variant", "object", "array"}:
                row.append(json.dumps(json.loads(value), indent=2, ensure_ascii=False))
            elif info["type"] == "real" and math.isnan(value):
                # Python str(nan) is "nan", whereas Snowflake JSON uses "NaN" (required by JDBC Double.parseDouble).
                row.append("NaN")
            else:
                row.append(str(value))
        result.append(row)
    return result
