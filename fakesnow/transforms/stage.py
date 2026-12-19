from __future__ import annotations

import uuid
from typing import TYPE_CHECKING

import snowflake.connector.errors
from duckdb import DuckDBPyConnection
from sqlglot import exp

from fakesnow.backend import decode_ident, encode_ident
from fakesnow.storage import is_table_stage
from fakesnow.types import Ident

if TYPE_CHECKING:
    from fakesnow.session_catalog import SessionCatalog


class TableStages:
    """Resolve implicit table stages, including session-local temporary tables."""

    def __init__(self, duck_conn: DuckDBPyConnection, catalog: SessionCatalog):
        self._duck_conn = duck_conn
        self._catalog = catalog
        self._session = uuid.uuid4().hex

    def resolve_for_copy(self, catalog: str, schema: str, stage_name: str, target: tuple[str, str, str]) -> str:
        """Resolve a table stage for loading, which is allowed only into its owning table."""
        rows = self._duck_conn.execute(self.lookup_sql(catalog, schema, stage_name)).fetchall()
        if not rows:
            raise not_found_error(f"{catalog}.{schema}.{stage_name}")
        owner = (catalog, schema, stage_name[1:])
        decoded_target = (decode_ident(target[0]), decode_ident(target[1]), decode_ident(target[2]))
        if owner != decoded_target:
            raise snowflake.connector.errors.ProgrammingError(
                msg=(
                    f"SQL compilation error:\nAccess to the stage area of a table ({owner[2]}) "
                    f"with the schema of another table ({decoded_target[2]}) is not allowed."
                ),
                errno=1023,
                sqlstate="42601",
            )
        return rows[0][0]

    def lookup_sql(self, catalog: str, schema: str, stage_name: str) -> str:
        """SQL returning the storage name of the table stage, or no rows if the table does not exist."""
        table_name = stage_name[1:]
        enc_catalog = encode_ident(catalog)
        enc_schema = encode_ident(schema)
        enc_table = encode_ident(table_name)
        if temp := self._catalog.resolve_qualified(enc_catalog, enc_schema, enc_table):
            storage = exp.Literal.string(f"{self._session}.{temp.temp_id}.%").sql(dialect="duckdb")
            return f"SELECT {storage}"

        logical_name = exp.Literal.string(f"{catalog}.{schema}.{stage_name}").sql(dialect="duckdb")
        catalog_lit = exp.Literal.string(enc_catalog).sql(dialect="duckdb")
        schema_lit = exp.Literal.string(enc_schema).sql(dialect="duckdb")
        table_lit = exp.Literal.string(enc_table).sql(dialect="duckdb")
        return f"""
            SELECT {logical_name}
            FROM duckdb_tables()
            WHERE NOT temporary
              AND database_name = {catalog_lit}
              AND schema_name = {schema_lit}
              AND table_name = {table_lit}
            LIMIT 1
        """


def not_found_error(fqname: str) -> snowflake.connector.errors.ProgrammingError:
    """Build a missing-stage error using Snowflake's table-stage identifier quoting."""
    namespace, _, stage_name = fqname.rpartition(".")
    if is_table_stage(stage_name):
        fqname = f"{namespace}.{exp.to_identifier(stage_name, quoted=True).sql(dialect='snowflake')}"
    return snowflake.connector.errors.ProgrammingError(
        msg=f"SQL compilation error:\nStage '{fqname}' does not exist or not authorized.",
        errno=2003,
        sqlstate="02000",
    )


def _normalise_stage_part(part: str) -> str:
    if is_table_stage(part):
        return f"%{Ident.parse(part[1:]).value}"
    return Ident.parse(part).value


def parts_from_var(var: str, current_database: str | None, current_schema: str | None) -> tuple[str, str, str]:
    parts = var.split(".")
    if len(parts) == 3:
        database_name = Ident.parse(parts[0]).value
        schema_name = Ident.parse(parts[1]).value
        name = _normalise_stage_part(parts[2])
    elif len(parts) == 2:
        assert current_database, "Current database must be set when stage name is not fully qualified"
        database_name = decode_ident(current_database)
        schema_name = Ident.parse(parts[0]).value
        name = _normalise_stage_part(parts[1])
    elif len(parts) == 1:
        assert current_database, "Current database must be set when stage name is not fully qualified"
        assert current_schema, "Current schema must be set when stage name is not fully qualified"
        database_name = decode_ident(current_database)
        schema_name = decode_ident(current_schema)
        name = _normalise_stage_part(parts[0])
    else:
        raise ValueError(f"Invalid stage name: {var}")

    return database_name, schema_name, name
