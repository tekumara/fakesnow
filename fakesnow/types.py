"""Core Snowflake domain types shared across the engine, catalog, and client adapters."""

from __future__ import annotations

import re
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from enum import IntEnum, StrEnum
from typing import Any, Literal

import pyarrow as pa

# Snowflake default column lengths and precisions.
DEFAULT_VARCHAR_LENGTH = 16777216
DEFAULT_BINARY_LENGTH = 8388608
DEFAULT_FIXED_PRECISION = 38
DEFAULT_FIXED_SCALE = 0
DEFAULT_TIME_PRECISION = 0
DEFAULT_TIME_SCALE = 9

_DECIMAL_RE = re.compile(r"\((\d+),(\d+)\)")


@dataclass(frozen=True)
class Ident:
    """A normalized logical Snowflake identifier (never DuckDB PUA-encoded)."""

    value: str

    @classmethod
    def parse(cls, raw: str) -> Ident:
        """Strip outer double quotes if quoted, otherwise fold to uppercase."""
        if len(raw) >= 2 and raw.startswith('"') and raw.endswith('"'):
            return cls(raw[1:-1])
        return cls(raw.upper())

    def __str__(self) -> str:
        return self.value


@dataclass(frozen=True)
class SchemaName:
    """A logical two-part Snowflake schema name."""

    database: Ident
    schema: Ident


@dataclass(frozen=True)
class ObjectName:
    """A logical three-part Snowflake object name."""

    database: Ident
    schema: Ident
    name: Ident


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
    "TIMESTAMP WITH TIME ZONE": TypeKind.TIMESTAMP_TZ,
    "TIMESTAMP_NS": TypeKind.TIMESTAMP_NTZ,
    "TIMESTAMP": TypeKind.TIMESTAMP_NTZ,
    "UBIGINT": TypeKind.FIXED,
    "VARCHAR": TypeKind.TEXT,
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
    def text(cls, length: int = DEFAULT_VARCHAR_LENGTH, byte_length: int | None = None) -> SnowflakeType:
        return cls(TypeKind.TEXT, length=length, byte_length=length if byte_length is None else byte_length)

    @classmethod
    def fixed(cls, precision: int = DEFAULT_FIXED_PRECISION, scale: int = DEFAULT_FIXED_SCALE) -> SnowflakeType:
        return cls(TypeKind.FIXED, precision=precision, scale=scale)

    @classmethod
    def real(cls) -> SnowflakeType:
        return cls(TypeKind.REAL)

    @classmethod
    def binary(cls, length: int = DEFAULT_BINARY_LENGTH) -> SnowflakeType:
        return cls(TypeKind.BINARY, length=length, byte_length=length)

    @classmethod
    def boolean(cls) -> SnowflakeType:
        return cls(TypeKind.BOOLEAN)

    @classmethod
    def date(cls) -> SnowflakeType:
        return cls(TypeKind.DATE)

    @classmethod
    def time(cls, precision: int = DEFAULT_TIME_PRECISION, scale: int = DEFAULT_TIME_SCALE) -> SnowflakeType:
        return cls(TypeKind.TIME, precision=precision, scale=scale)

    @classmethod
    def timestamp_ntz(cls, precision: int = DEFAULT_TIME_PRECISION, scale: int = DEFAULT_TIME_SCALE) -> SnowflakeType:
        return cls(TypeKind.TIMESTAMP_NTZ, precision=precision, scale=scale)

    @classmethod
    def timestamp_ltz(cls, precision: int = DEFAULT_TIME_PRECISION, scale: int = DEFAULT_TIME_SCALE) -> SnowflakeType:
        return cls(TypeKind.TIMESTAMP_LTZ, precision=precision, scale=scale)

    @classmethod
    def timestamp_tz(cls, precision: int = DEFAULT_TIME_PRECISION, scale: int = DEFAULT_TIME_SCALE) -> SnowflakeType:
        return cls(TypeKind.TIMESTAMP_TZ, precision=precision, scale=scale)

    @classmethod
    def variant(cls) -> SnowflakeType:
        return cls(TypeKind.VARIANT)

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
        if kind in {TypeKind.TIME, TypeKind.TIMESTAMP_NTZ, TypeKind.TIMESTAMP_LTZ, TypeKind.TIMESTAMP_TZ}:
            return cls(kind, precision=DEFAULT_TIME_PRECISION, scale=DEFAULT_TIME_SCALE)
        if kind == TypeKind.BINARY:
            return cls.binary()
        return cls(kind)

    def arrow_type(self) -> pa.DataType:
        """Default PyArrow physical type for constructing synthetic Python results."""
        if self.kind in {TypeKind.TEXT, TypeKind.VARIANT, TypeKind.OBJECT, TypeKind.ARRAY}:
            return pa.string()
        if self.kind == TypeKind.FIXED:
            return pa.int64()
        if self.kind == TypeKind.REAL:
            return pa.float64()
        if self.kind == TypeKind.BOOLEAN:
            return pa.bool_()
        if self.kind == TypeKind.BINARY:
            return pa.binary()
        if self.kind == TypeKind.DATE:
            return pa.date32()
        if self.kind == TypeKind.TIME:
            return pa.time64("us")
        if self.kind == TypeKind.TIMESTAMP_TZ:
            return pa.timestamp("us", tz="UTC")
        return pa.timestamp("us")


@dataclass(frozen=True)
class Column:
    """A single column in a Snowflake result set."""

    name: str
    type: SnowflakeType
    nullable: bool = True
    database: str = ""
    schema: str = ""
    table: str = ""
    collation: str | None = None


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
    SCL = 0x4000
    USE = 0x4300
    SHOW = 0x4400
    DESCRIBE = 0x4500
    TCL = 0x5000
    DDL = 0x6000

    @property
    def is_dml(self) -> bool:
        """Statements clients treat as DML (reporting affected rows rather than a result set)."""
        return self in DML_STATEMENT_TYPES


DML_STATEMENT_TYPES = frozenset(
    {
        StatementType.DML,
        StatementType.INSERT,
        StatementType.UPDATE,
        StatementType.DELETE,
        StatementType.MERGE,
        StatementType.MULTI_INSERT,
    }
)


@dataclass(frozen=True)
class QueryResult:
    """Canonical result of executing a Snowflake statement."""

    sfqid: str
    statement_type: StatementType
    columns: tuple[Column, ...]
    table: pa.Table
    rowcount: int
    # Populated during the incremental migration until Phase 5 removes AST-side-channel flags.
    transformed: Any = None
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
        transformed: Any = None,  # noqa: ANN401
        is_batch: bool = False,
        is_put: bool = False,
    ) -> QueryResult:
        """Build a QueryResult directly from Python rows without a DuckDB round-trip."""
        col_tuple = tuple(columns)
        arrays = [pa.array([row[i] for row in rows], type=col.type.arrow_type()) for i, col in enumerate(col_tuple)]
        schema = pa.schema([pa.field(col.name, col.type.arrow_type(), nullable=col.nullable) for col in col_tuple])
        table = pa.Table.from_arrays(arrays, schema=schema)
        return cls(
            sfqid=sfqid or str(uuid.uuid4()),
            statement_type=statement_type,
            columns=col_tuple,
            table=table,
            rowcount=table.num_rows if rowcount is None else rowcount,
            transformed=transformed,
            is_batch=is_batch,
            is_put=is_put,
        )

    @classmethod
    def status(
        cls,
        message: str = "Statement executed successfully.",
        *,
        sfqid: str | None = None,
        statement_type: StatementType = StatementType.DDL,
        transformed: Any = None,  # noqa: ANN401
    ) -> QueryResult:
        """Build a single-row status result."""
        return cls.from_rows(
            (Column("status", SnowflakeType.text()),),
            ((message,),),
            sfqid=sfqid,
            statement_type=statement_type,
            rowcount=1,
            transformed=transformed,
        )

    @classmethod
    def dml_counts(
        cls,
        counts: Sequence[tuple[str, int]],
        *,
        sfqid: str | None = None,
        statement_type: StatementType = StatementType.DML,
        rowcount: int | None = None,
        transformed: Any = None,  # noqa: ANN401
        is_batch: bool = False,
    ) -> QueryResult:
        """Build a single-row DML affected-count result."""
        columns = tuple(Column(name, SnowflakeType.fixed()) for name, _ in counts)
        row = tuple(count for _, count in counts)
        total = sum(row) if rowcount is None else rowcount
        return cls.from_rows(
            columns,
            (row,),
            sfqid=sfqid,
            statement_type=statement_type,
            rowcount=total,
            transformed=transformed,
            is_batch=is_batch,
        )


@dataclass(frozen=True)
class UploadSpec:
    """Resolved internal-stage PUT upload plan returned to client adapters."""

    sfqid: str
    stage_name: str
    directory: str
    stage_path: str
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


ErrorKind = Literal["programming", "integrity", "operational", "database"]


class SnowflakeError(Exception):
    """Engine-level Snowflake error mapped to DB-API or HTTP error responses at the edge."""

    def __init__(
        self,
        msg: str,
        errno: int | None = None,
        sqlstate: str | None = None,
        *,
        kind: ErrorKind = "programming",
    ) -> None:
        super().__init__(msg)
        self.msg = msg
        self.errno = errno
        self.sqlstate = sqlstate
        self.kind = kind
