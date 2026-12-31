"""Core Snowflake domain types shared across the engine, catalog, and client adapters."""

from __future__ import annotations

import re
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, replace
from enum import IntEnum, StrEnum
from typing import Any

import pyarrow as pa

# Snowflake server version reported by CURRENT_VERSION() and in login responses.
# Clients gate on the major version (e.g. flyway refuses versions below Snowflake 3).
SERVER_VERSION = "10.0.0"

# Snowflake default column lengths and precisions.
DEFAULT_VARCHAR_LENGTH = 16777216
# Snowflake's maximum VARCHAR byte size is 128 MiB; UTF-8 characters use up to 4 bytes.
MAX_VARCHAR_OCTET_LENGTH = 134217728
DEFAULT_BINARY_LENGTH = 8388608
DEFAULT_FIXED_PRECISION = 38
DEFAULT_FIXED_SCALE = 0
DEFAULT_TIME_PRECISION = 0
DEFAULT_TIME_SCALE = 9
UNITS_PER_SECOND = {"s": 1, "ms": 1_000, "us": 1_000_000, "ns": 1_000_000_000}

_DECIMAL_RE = re.compile(r"\((\d+),(\d+)\)")


def normalize_ident(raw: str) -> str:
    """Strip outer double quotes if quoted, otherwise fold to uppercase."""
    if len(raw) >= 2 and raw.startswith('"') and raw.endswith('"'):
        return raw[1:-1]
    return raw.upper()


class TypeKind(StrEnum):
    """Canonical Snowflake logical type names (matching wire rowtype lowercase names)."""

    FIXED = "fixed"
    REAL = "real"
    TEXT = "text"
    BINARY = "binary"
    BOOLEAN = "boolean"
    DATE = "date"
    TIME = "time"
    TIMESTAMP_NTZ = "timestamp_ntz"
    TIMESTAMP_LTZ = "timestamp_ltz"
    TIMESTAMP_TZ = "timestamp_tz"
    VARIANT = "variant"
    OBJECT = "object"
    ARRAY = "array"


_DUCKDB_TO_KIND: dict[str, TypeKind] = {
    '"NULL"': TypeKind.TEXT,
    "BIGINT": TypeKind.FIXED,
    "BLOB": TypeKind.BINARY,
    "BOOLEAN": TypeKind.BOOLEAN,
    "DATE": TypeKind.DATE,
    "DECIMAL": TypeKind.FIXED,
    "DOUBLE": TypeKind.REAL,
    "HUGEINT": TypeKind.FIXED,
    "INTEGER": TypeKind.FIXED,
    "JSON": TypeKind.VARIANT,
    "TIME": TypeKind.TIME,
    "TIME_NS": TypeKind.TIME,
    "TIMESTAMP WITH TIME ZONE": TypeKind.TIMESTAMP_LTZ,
    "TIMESTAMP_S": TypeKind.TIMESTAMP_NTZ,
    "TIMESTAMP_MS": TypeKind.TIMESTAMP_NTZ,
    "TIMESTAMP_NS": TypeKind.TIMESTAMP_NTZ,
    "TIMESTAMP": TypeKind.TIMESTAMP_NTZ,
    "UBIGINT": TypeKind.FIXED,
    "VARCHAR": TypeKind.TEXT,
}


_ARROW_TYPES: dict[TypeKind, pa.DataType] = {
    TypeKind.TEXT: pa.string(),
    TypeKind.VARIANT: pa.string(),
    TypeKind.OBJECT: pa.string(),
    TypeKind.ARRAY: pa.string(),
    TypeKind.FIXED: pa.int64(),
    TypeKind.REAL: pa.float64(),
    TypeKind.BOOLEAN: pa.bool_(),
    TypeKind.BINARY: pa.binary(),
    TypeKind.DATE: pa.date32(),
    TypeKind.TIME: pa.time64("us"),
    TypeKind.TIMESTAMP_LTZ: pa.timestamp("us", tz="UTC"),
    TypeKind.TIMESTAMP_TZ: pa.timestamp("us", tz="UTC"),
}


@dataclass(frozen=True)
class SnowflakeType:
    """Canonical Snowflake column type with length, precision, and scale metadata."""

    kind: TypeKind
    precision: int | None = None
    scale: int | None = None
    length: int | None = None
    byte_length: int | None = None

    @classmethod
    def text(cls, length: int = DEFAULT_VARCHAR_LENGTH) -> SnowflakeType:
        return cls(TypeKind.TEXT, length=length, byte_length=length)

    @classmethod
    def fixed(cls, precision: int = DEFAULT_FIXED_PRECISION, scale: int = DEFAULT_FIXED_SCALE) -> SnowflakeType:
        return cls(TypeKind.FIXED, precision=precision, scale=scale)

    @classmethod
    def from_duckdb(cls, duckdb_type: str) -> SnowflakeType:
        """Convert a DuckDB logical type string to its canonical SnowflakeType."""
        is_decimal = duckdb_type.startswith("DECIMAL")
        kind = _DUCKDB_TO_KIND.get("DECIMAL" if is_decimal else duckdb_type)
        if kind is None:
            raise NotImplementedError(f"for column type {duckdb_type}")

        if is_decimal:
            match = _DECIMAL_RE.search(duckdb_type)
            precision = int(match[1]) if match else DEFAULT_FIXED_PRECISION
            scale = int(match[2]) if match else DEFAULT_FIXED_SCALE
            return cls.fixed(precision=precision, scale=scale)
        if kind == TypeKind.FIXED:
            return cls.fixed()
        if kind == TypeKind.TEXT:
            return cls.text()
        if kind in TEMPORAL_KINDS:
            return cls(kind, precision=DEFAULT_TIME_PRECISION, scale=DEFAULT_TIME_SCALE)
        if kind == TypeKind.BINARY:
            return cls(TypeKind.BINARY, length=DEFAULT_BINARY_LENGTH, byte_length=DEFAULT_BINARY_LENGTH)
        return cls(kind)

    def arrow_type(self) -> pa.DataType:
        """Default PyArrow physical type for constructing synthetic Python results."""
        return _ARROW_TYPES.get(self.kind, pa.timestamp("us"))

    def apply_meta(self, meta: ColumnMeta) -> SnowflakeType:
        """Apply erased Snowflake ColumnMeta overrides (TIMESTAMP_TZ kind, scale 0..9, and length)."""
        if self.kind in TEMPORAL_KINDS and (meta.data_type or meta.scale is not None):
            return replace(
                self,
                kind=meta.data_type if self.kind == TypeKind.TIMESTAMP_LTZ and meta.data_type else self.kind,
                scale=meta.scale if meta.scale is not None else self.scale,
            )
        if self.kind in (TypeKind.TEXT, TypeKind.BINARY) and meta.length is not None:
            return replace(self, length=meta.length, byte_length=meta.length)
        return self


TEMPORAL_KINDS: frozenset[TypeKind] = frozenset(
    {TypeKind.TIME, TypeKind.TIMESTAMP_NTZ, TypeKind.TIMESTAMP_LTZ, TypeKind.TIMESTAMP_TZ}
)


def duckdb_type_kind(duckdb_type: str) -> TypeKind | None:
    """Return canonical Snowflake TypeKind for a DuckDB logical type string (or None if unknown)."""
    return _DUCKDB_TO_KIND.get("DECIMAL" if duckdb_type.startswith("DECIMAL") else duckdb_type)


def _join_length(a: int | None, b: int | None) -> int | None:
    if a is not None and b is not None:
        return max(a, b)
    # BINARY max equals DEFAULT_BINARY_LENGTH (< DEFAULT_VARCHAR_LENGTH), so only VARCHAR can exceed 16M.
    other = a if b is None else b
    return other if other is not None and other > DEFAULT_VARCHAR_LENGTH else None


@dataclass(frozen=True)
class ColumnMeta:
    """DuckDB-erased Snowflake column type attributes stored in the catalog and propagated by plan_types."""

    data_type: TypeKind | None = None
    length: int | None = None
    scale: int | None = None
    is_fixed: bool | None = None

    def __bool__(self) -> bool:
        return (
            self.data_type is not None or self.length is not None or self.scale is not None or self.is_fixed is not None
        )

    def join(self, other: ColumnMeta) -> ColumnMeta:
        """Combine erased attributes across branches (UNION / COALESCE / CASE / VALUES)."""
        return ColumnMeta(
            data_type=TypeKind.TIMESTAMP_TZ if TypeKind.TIMESTAMP_TZ in (self.data_type, other.data_type) else None,
            length=_join_length(self.length, other.length),
            scale=None if self.scale is None or other.scale is None else max(self.scale, other.scale),
            is_fixed=False if False in (self.is_fixed, other.is_fixed) else None,
        )

    def for_duckdb_type(self, duckdb_type: str) -> ColumnMeta:
        """Restrict attributes to those valid for a DuckDB physical type."""
        kind = _DUCKDB_TO_KIND.get(duckdb_type)
        if kind == TypeKind.TIMESTAMP_LTZ:
            return ColumnMeta(data_type=self.data_type, scale=self.scale)
        if kind in (TypeKind.TIME, TypeKind.TIMESTAMP_NTZ, TypeKind.TIMESTAMP_TZ):
            return ColumnMeta(scale=self.scale)
        if kind == TypeKind.TEXT:
            return ColumnMeta(length=self.length)
        if kind == TypeKind.BINARY:
            return ColumnMeta(length=self.length, is_fixed=self.is_fixed)
        return EMPTY_COLUMN_META


EMPTY_COLUMN_META = ColumnMeta()
ERASABLE_DUCKDB_TYPES: frozenset[str] = frozenset(
    dt
    for dt, kind in _DUCKDB_TO_KIND.items()
    if kind in (TypeKind.TEXT, TypeKind.BINARY, TypeKind.TIME, TypeKind.TIMESTAMP_NTZ, TypeKind.TIMESTAMP_LTZ)
)


@dataclass(frozen=True)
class Column:
    """A single column in a Snowflake result set."""

    name: str
    type: SnowflakeType


class StatementType(IntEnum):
    """Snowflake statementTypeId values returned to clients.

    See net.snowflake.client.core.SFStatementType in snowflake-jdbc, and
    STATEMENT_TYPE_ID_DML_SET in snowflake-connector-python.
    """

    UNKNOWN = 0x0000
    SELECT = 0x1000
    DML = 0x3000
    INSERT = 0x3100
    UPDATE = 0x3200
    DELETE = 0x3300
    MERGE = 0x3400
    MULTI_INSERT = 0x3500
    COPY = 0x3600
    USE = 0x4300
    SHOW = 0x4400
    DESCRIBE = 0x4500
    TCL = 0x5000
    DDL = 0x6000

    @property
    def is_dml(self) -> bool:
        """Statements clients treat as DML (reporting affected rows rather than a result set)."""
        return StatementType.DML <= self <= StatementType.MULTI_INSERT


@dataclass(frozen=True)
class QueryResult:
    """Canonical result of executing a Snowflake statement."""

    sfqid: str
    statement_type: StatementType
    columns: tuple[Column, ...]
    table: pa.Table
    rowcount: int
    is_batch: bool = False
    is_put: bool = False

    @classmethod
    def from_rows(
        cls,
        columns: Sequence[Column],
        rows: Sequence[Sequence[Any]],
        *,
        sfqid: str | None = None,
        statement_type: StatementType = StatementType.UNKNOWN,
        rowcount: int | None = None,
        is_put: bool = False,
    ) -> QueryResult:
        """Build a QueryResult directly from Python rows without a DuckDB round-trip."""
        col_tuple = tuple(columns)
        arrays = [pa.array([row[i] for row in rows], type=col.type.arrow_type()) for i, col in enumerate(col_tuple)]
        table = pa.Table.from_arrays(arrays, names=[col.name for col in col_tuple])
        return cls(
            sfqid=sfqid or str(uuid.uuid4()),
            statement_type=statement_type,
            columns=col_tuple,
            table=table,
            rowcount=table.num_rows if rowcount is None else rowcount,
            is_put=is_put,
        )

    @classmethod
    def status(
        cls,
        message: str = "Statement executed successfully.",
        *,
        sfqid: str | None = None,
        statement_type: StatementType = StatementType.DDL,
        is_put: bool = False,
    ) -> QueryResult:
        """Build a single-row status result."""
        return cls.from_rows(
            (Column("status", SnowflakeType.text()),),
            ((message,),),
            sfqid=sfqid,
            statement_type=statement_type,
            rowcount=1,
            is_put=is_put,
        )

    @classmethod
    def dml_counts(
        cls,
        counts: Sequence[tuple[str, int]],
        *,
        statement_type: StatementType = StatementType.DML,
    ) -> QueryResult:
        """Build a single-row DML affected-count result."""
        columns = tuple(Column(name, SnowflakeType.fixed()) for name, _ in counts)
        row = tuple(count for _, count in counts)
        return cls.from_rows(
            columns,
            (row,),
            statement_type=statement_type,
            rowcount=sum(row),
        )


@dataclass(frozen=True)
class UploadSpec:
    """Resolved internal-stage PUT upload plan returned to client adapters."""

    sfqid: str
    stage_name: str
    directory: str
    source: str
    auto_compress: bool


@dataclass(frozen=True)
class DescribeResult:
    """Result of describing a statement without executing it."""

    sfqid: str | None
    statement_type: StatementType
    columns: tuple[Column, ...] | None
    num_binds: int
    array_bind_supported: bool
