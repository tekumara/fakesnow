from __future__ import annotations

import json
from typing import Any, cast

import snowflake.connector.errors
from duckdb import DuckDBPyConnection

from fakesnow.transforms.stage import parts_from_var

# Defaults for the CSV format options handle_csv (fakesnow/copy_into.py) understands.
CSV_DEFAULT_OPTIONS: dict[str, Any] = {
    "FIELD_DELIMITER": ",",
    "SKIP_HEADER": 0,
    # Snowflake's real default is \, but DuckDB can't replicate escaping unenclosed
    # fields, so handle_csv only accepts NONE. Report the value fakesnow honors.
    "ESCAPE_UNENCLOSED_FIELD": "NONE",
    "FIELD_OPTIONALLY_ENCLOSED_BY": "NONE",
    "NULL_IF": ["\\N"],
    "COMPRESSION": "AUTO",
    "EMPTY_FIELD_AS_NULL": True,
}


def lookup_file_format(
    duck_conn: DuckDBPyConnection,
    name: str,
    current_database: str | None,
    current_schema: str | None,
) -> dict[str, Any]:
    """Return the named format's options for COPY, raising if it does not exist."""
    database_name, schema_name, format_name = parts_from_var(name, current_database, current_schema)

    rows = duck_conn.execute(
        """
        SELECT options FROM _fs_global._fs_information_schema._fs_file_formats
        WHERE database_name = ? AND schema_name = ? AND name = ?
        """,
        (database_name, schema_name, format_name),
    ).fetchall()
    if rows:
        return cast(dict[str, Any], json.loads(rows[0][0]))

    raise snowflake.connector.errors.ProgrammingError(
        msg=f"SQL compilation error:\nFile format '{format_name}' does not exist or not authorized.",
        errno=2003,
        sqlstate="02000",
    )
