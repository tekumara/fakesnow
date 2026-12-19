"""SHOW and DESCRIBE SQL builders using unified scope parsing and parameterized filters."""

from __future__ import annotations

from dataclasses import dataclass
from string import Template
from typing import Any, Literal

import snowflake.connector.errors
import sqlglot
from sqlglot import Expr, TokenType, exp

from fakesnow.backend import decode_ident, encode_ident, sql_decode
from fakesnow.catalog.store import TableMetadataStore


@dataclass(frozen=True)
class ShowQuery:
    """Compiled DuckDB query for a SHOW statement.

    When `bind_expr` is set (currently only `SHOW INDEXES IN TABLE <t>`), the caller runs
    catalog table binding on `bind_expr` so temporary tables and missing-table checks resolve.
    """

    sql: str
    params: tuple[Any, ...] = ()
    bind_expr: Expr | None = None


def is_show_statement(expression: Expr) -> bool:
    """Return True if `expression` is a SHOW statement handled by the catalog."""
    if isinstance(expression, exp.Show):
        return True
    if (
        isinstance(expression, exp.Command)
        and isinstance(expression.this, str)
        and expression.this.upper() == "SHOW"
        and isinstance(expression.expression, str)
    ):
        text = expression.expression.upper().lstrip()
        if text.startswith("USER FUNCTIONS"):
            return True
        tokens = sqlglot.tokenize(expression.expression, read="snowflake")
        if tokens and tokens[0].token_type == TokenType.VAR and tokens[0].text.upper() == "PARAMETERS":
            return True
    return False


def _ident_logical(node: Expr | None) -> str | None:
    if not isinstance(node, exp.Identifier):
        return None
    return node.name if node.quoted else node.name.upper()


def _parse_show_scope(
    expression: exp.Show,
    current_database: str | None,
    current_schema: str | None,
    *,
    table_is_schema: bool = False,
    default_schema: bool = True,
    allow_table: bool = False,
) -> tuple[str | None, str | None, str | None]:
    """Resolve Snowflake SHOW scope clauses into logical (database, schema, table) filters."""
    scope_kind = expression.args.get("scope_kind")
    table = expression.find(exp.Table)

    if scope_kind == "ACCOUNT":
        return None, None, None
    if scope_kind == "DATABASE":
        catalog = (_ident_logical(table.this) if table else None) or current_database
        return catalog, None, None
    if scope_kind == "SCHEMA" or (table_is_schema and scope_kind == "TABLE"):
        if table:
            catalog = _ident_logical(table.args.get("db")) or current_database
            schema = _ident_logical(table.this)
            return catalog, schema, None
        return current_database, current_schema, None
    if allow_table and scope_kind in ("TABLE", "VIEW"):
        if not table:
            raise ValueError(f"SHOW {expression.name} with {scope_kind} scope requires a table")
        catalog = _ident_logical(table.args.get("catalog")) or current_database
        schema = _ident_logical(table.args.get("db")) or current_schema
        return catalog, schema, _ident_logical(table.this)
    if not scope_kind:
        return current_database, (current_schema if default_schema else None), None

    raise NotImplementedError(f"SHOW {expression.name} with scope {scope_kind}: {expression.sql(dialect='snowflake')}")


def _like_pattern(expression: exp.Show) -> str | None:
    like = expression.args.get("like")
    if isinstance(like, (exp.Literal, exp.RawString)):
        return str(like.this)
    return None


def _build_where(filters: list[tuple[str, Any]], *, like: tuple[str, str] | None = None) -> tuple[str, list[Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    for col, val in filters:
        if val is not None:
            clauses.append(f"{col} = ?")
            params.append(val)
    if like is not None:
        col, pattern = like
        clauses.append(f"{col} ILIKE ?")
        params.append(pattern)
    where_sql = f" WHERE {' AND '.join(clauses)}" if clauses else ""
    return where_sql, params


_SQL_SHOW_WAREHOUSES = """
SELECT
    'FAKESNOW_WAREHOUSE' as name,
    'STARTED' as state,
    'STANDARD' as type,
    'X-Small' as size,
    1 as min_cluster_count,
    1 as max_cluster_count,
    1 as started_clusters,
    0 as running,
    0 as queued,
    'N' as is_default,
    'N' as is_current,
    600 as auto_suspend,
    'true' as auto_resume,
    -- nb: deliberate space before '100' to match Snowflake's output
    ' 100' as available,
    '0' as provisioning,
    '0' as quiescing,
    '0' as other,
    '1970-01-01 00:00:00.000000 UTC'::timestamptz as created_on,
    '1970-01-01 00:00:00.000000 UTC'::timestamptz as resumed_on,
    '1970-01-01 00:00:00.000000 UTC'::timestamptz as updated_on,
    'SYSADMIN' as owner,
    '' as comment,
    'false' as enable_query_acceleration,
    8 as query_acceleration_max_scale_factor,
    'null' as resource_monitor,
    0 as actives,
    0 as pendings,
    0 as failed,
    0 as suspended,
    '123456789012' as uuid,
    'STANDARD' as scaling_policy,
    NULL as budget,
    'ROLE' as owner_role_type,
    NULL as resource_constraint
"""

_SHOW_INDEXES_TERSE_SQL = """
    SELECT
        NULL::TIMESTAMPTZ AS created_on,
        NULL::VARCHAR AS name,
        NULL::VARCHAR AS kind,
        NULL::VARCHAR AS database_name,
        NULL::VARCHAR AS schema_name
    WHERE FALSE
"""

_SHOW_INDEXES_SQL = """
    SELECT
        NULL::TIMESTAMPTZ AS created_on,
        NULL::VARCHAR AS name,
        NULL::VARCHAR AS is_unique,
        NULL::VARCHAR AS "table",
        NULL::VARCHAR AS columns,
        NULL::VARCHAR AS included_columns,
        NULL::VARCHAR AS database_name,
        NULL::VARCHAR AS schema_name,
        NULL::VARCHAR AS owner,
        NULL::VARCHAR AS status,
        NULL::VARCHAR AS status_info,
        NULL::VARCHAR AS owner_role_type
    WHERE FALSE
"""

_SHOW_INDEXES_IN_TABLE_SQL = """
    SELECT
        NULL::TIMESTAMPTZ AS created_on,
        NULL::VARCHAR AS name,
        NULL::VARCHAR AS is_unique,
        NULL::VARCHAR AS "table",
        NULL::VARCHAR AS key_expressions,
        NULL::VARCHAR AS included_expressions,
        NULL::VARCHAR AS database_name,
        NULL::VARCHAR AS schema_name,
        NULL::VARCHAR AS owner,
        NULL::VARCHAR AS status,
        NULL::VARCHAR AS status_info,
        NULL::VARCHAR AS owner_role_type,
        NULL::VARCHAR AS kind,
        NULL::DECIMAL(9, 0) AS progress_percentage,
        NULL::BIGINT AS storage_bytes
    WHERE FALSE
"""


def _show_parameters(expression: exp.Command) -> ShowQuery:
    tokens = sqlglot.tokenize(str(expression.expression), read="snowflake")
    tokens = tokens[1:]
    like_val: str | None = None
    if (
        len(tokens) >= 2
        and tokens[0].token_type == TokenType.LIKE
        and tokens[1].token_type in (TokenType.STRING, TokenType.RAW_STRING)
    ):
        like_val = tokens[1].text
        tokens = tokens[2:]
    if tokens and [t.token_type for t in tokens] not in (
        [TokenType.IN, TokenType.SESSION],
        [TokenType.FOR, TokenType.SESSION],
    ):
        raise NotImplementedError(expression.sql(dialect="snowflake"))

    sql = """
        SELECT * FROM (VALUES
            ('QUOTED_IDENTIFIERS_IGNORE_CASE', 'false', 'false', '',
             'If true, the case of quoted identifiers is ignored', 'BOOLEAN'),
            ('TIMEZONE', 'Etc/UTC', 'America/Los_Angeles', 'ACCOUNT', 'time zone', 'STRING')
        ) AS parameters("key", "value", "default", "level", "description", "type")
    """
    if like_val is not None:
        return ShowQuery(sql=f'{sql} WHERE "key" ILIKE ?', params=(like_val,))
    return ShowQuery(sql=sql)


def _show_keys(
    expression: exp.Show,
    current_database: str | None,
    current_schema: str | None,
    *,
    kind: Literal["PRIMARY", "UNIQUE", "FOREIGN"],
) -> ShowQuery:
    catalog, schema, table = _parse_show_scope(
        expression,
        current_database,
        current_schema,
        default_schema=False,
        allow_table=True,
    )
    pkey_name = f"LOWER({sql_decode('''CONCAT(database_name, '_', schema_name, '_', table_name, '_pkey')''')})"
    declared = "_fs_global._fs_information_schema._fs_constraints"
    if kind == "FOREIGN":
        select_sql = f"""
            SELECT
                to_timestamp(0)::timestamptz as created_on,
                '' as pk_database_name,
                '' as pk_schema_name,
                '' as pk_table_name,
                '' as pk_column_name,
                {sql_decode("unnest(constraint_column_names)")} as pk_column_name,
                {sql_decode("database_name")} as fk_database_name,
                {sql_decode("schema_name")} as fk_schema_name,
                {sql_decode("table_name")} as fk_table_name,
                {sql_decode("unnest(constraint_column_names)")} as fk_column_name,
                1 as key_sequence,
                'NO ACTION' as update_rule,
                'NO ACTION' as delete_rule,
                {pkey_name} AS fk_name,
                {pkey_name} AS pk_name,
                'NOT DEFERRABLE' as deferrability,
                'false' as rely,
                null as "comment"
            FROM {declared}
            WHERE constraint_type = 'PRIMARY KEY'
        """
    else:
        declared_type = "PRIMARY KEY" if kind == "PRIMARY" else "UNIQUE"
        select_sql = f"""
            SELECT
                to_timestamp(0)::timestamptz as created_on,
                {sql_decode("database_name")} as database_name,
                {sql_decode("schema_name")} as schema_name,
                {sql_decode("table_name")} as table_name,
                {sql_decode("unnest(constraint_column_names)")} as column_name,
                1 as key_sequence,
                {pkey_name} AS constraint_name,
                'false' as rely,
                null as "comment"
            FROM {declared}
            WHERE constraint_type = '{declared_type}'
        """

    extra: list[str] = []
    params: list[Any] = []
    if catalog:
        extra.append("database_name = ?")
        params.append(encode_ident(catalog))
    if schema:
        extra.append("schema_name = ?")
        params.append(encode_ident(schema))
    if table:
        extra.append("table_name = ?")
        params.append(encode_ident(table))
    if extra:
        select_sql = f"{select_sql} AND {' AND '.join(extra)}"
    return ShowQuery(sql=select_sql, params=tuple(params))


def _encode_table_identifiers(table: exp.Table) -> exp.Table:
    """Encode identifiers in an un-lowered Table node for DuckDB + Catalog binding."""
    encoded = table.copy()
    for ident in encoded.find_all(exp.Identifier):
        logical = ident.name if ident.quoted else ident.name.upper()
        ident.set("this", encode_ident(logical))
        ident.set("quoted", True)
    return encoded


def _show_indexes(
    expression: exp.Show,
    current_database: str | None,
    store: TableMetadataStore,
) -> ShowQuery:
    scope_kind = expression.args.get("scope_kind")
    table_expr = expression.find(exp.Table)

    if scope_kind not in (None, "ACCOUNT", "DATABASE", "SCHEMA", "TABLE"):
        raise snowflake.connector.errors.ProgrammingError(
            msg=(
                "SQL compilation error:\n"
                f"Unsupported statement type 'Cannot show objects of type KEY VALUE TABLE INDEX in {scope_kind}'."
            ),
            errno=2041,
            sqlstate="42601",
        )

    if scope_kind in ("DATABASE", "SCHEMA") and table_expr is not None:
        if scope_kind == "DATABASE":
            db_name = None if table_expr.db else _ident_logical(table_expr.this)
            ok = bool(db_name and store.show_database_exists(db_name))
        else:
            db = _ident_logical(table_expr.args.get("db")) or current_database
            raw_schema = _ident_logical(table_expr.this)
            schema = "information_schema" if raw_schema == "INFORMATION_SCHEMA" else raw_schema
            ok = bool(not table_expr.catalog and db and schema and store.show_schema_exists(db, schema))
        if not ok:
            raise snowflake.connector.errors.ProgrammingError(
                msg="SQL compilation error:\nObject does not exist, or operation cannot be performed.",
                errno=2043,
                sqlstate="02000",
            )

    table = table_expr if scope_kind == "TABLE" else None
    sql = (
        _SHOW_INDEXES_TERSE_SQL
        if expression.args.get("terse")
        else (_SHOW_INDEXES_IN_TABLE_SQL if table else _SHOW_INDEXES_SQL)
    )
    if table is not None:
        select = sqlglot.parse_one(sql, read="duckdb")
        assert isinstance(select, exp.Select)
        select = select.from_(_encode_table_identifiers(table))
        return ShowQuery(sql="", bind_expr=select)
    return ShowQuery(sql=sql)


def build_show_query(
    expression: Expr,
    current_database: str | None,
    current_schema: str | None,
    store: TableMetadataStore,
) -> ShowQuery:
    """Compile any Snowflake SHOW statement into a DuckDB ShowQuery."""
    if isinstance(expression, exp.Command):
        text = str(expression.expression).upper().lstrip()
        if text.startswith("USER FUNCTIONS"):
            return ShowQuery(sql="SELECT * FROM _fs_global._fs_information_schema._fs_show_functions")
        return _show_parameters(expression)

    assert isinstance(expression, exp.Show)
    show = expression.name.upper()

    if show == "DATABASES":
        return ShowQuery(sql="SELECT * FROM _fs_global._fs_information_schema._fs_show_databases")
    if show == "FUNCTIONS":
        return ShowQuery(sql="SELECT * FROM _fs_global._fs_information_schema._fs_show_functions")
    if show == "PROCEDURES":
        return ShowQuery(sql="SELECT * FROM _fs_global._fs_information_schema._fs_show_procedures")
    if show == "USERS":
        return ShowQuery(sql="SELECT * FROM _fs_global._fs_information_schema._fs_users")
    if show == "WAREHOUSES":
        return ShowQuery(sql=_SQL_SHOW_WAREHOUSES)
    if show == "INDEXES":
        return _show_indexes(expression, current_database, store)
    if show == "PRIMARY KEYS":
        return _show_keys(expression, current_database, current_schema, kind="PRIMARY")
    if show == "UNIQUE KEYS":
        return _show_keys(expression, current_database, current_schema, kind="UNIQUE")
    if show == "IMPORTED KEYS":
        return _show_keys(expression, current_database, current_schema, kind="FOREIGN")

    if show == "SCHEMAS":
        catalog, _, _ = _parse_show_scope(expression, current_database, current_schema, default_schema=False)
        like = _like_pattern(expression)
        where_sql, params = _build_where(
            [("database_name", catalog)],
            like=("name", like) if like is not None else None,
        )
        return ShowQuery(
            sql=f"SELECT * FROM _fs_global._fs_information_schema._fs_show_schemas{where_sql}",
            params=tuple(params),
        )

    if show == "COLUMNS":
        catalog, schema, table = _parse_show_scope(expression, current_database, current_schema, allow_table=True)
        where_sql, params = _build_where([("database_name", catalog), ("schema_name", schema), ("table_name", table)])
        return ShowQuery(
            sql=f"SELECT * FROM _fs_global._fs_information_schema._fs_show_columns{where_sql}",
            params=tuple(params),
        )

    if show == "STAGES":
        catalog, schema, _ = _parse_show_scope(expression, current_database, current_schema, table_is_schema=True)
        where_sql, params = _build_where([("database_name", catalog), ("schema_name", schema)])
        return ShowQuery(
            sql=f"SELECT * FROM _fs_global._fs_information_schema._fs_stages{where_sql}",
            params=tuple(params),
        )

    if show == "SEQUENCES":
        catalog, schema, _ = _parse_show_scope(expression, current_database, current_schema)
        where_sql, params = _build_where([("database_name", catalog), ("schema_name", schema)])
        return ShowQuery(
            sql=f"SELECT * FROM _fs_global._fs_information_schema._fs_show_sequences{where_sql}",
            params=tuple(params),
        )

    if show in {"OBJECTS", "TABLES", "VIEWS", "FILE FORMATS"}:
        catalog, schema, _ = _parse_show_scope(
            expression,
            current_database,
            current_schema,
            table_is_schema=(show == "FILE FORMATS"),
        )
        if expression.args.get("terse") and show == "VIEWS":
            columns_clause = "created_on, name, 'VIEW' as kind, database_name, schema_name"
        elif expression.args.get("terse"):
            columns_clause = "created_on, name, kind, database_name, schema_name"
        else:
            columns_clause = "*"
        like = _like_pattern(expression)
        where_sql, params = _build_where(
            [("database_name", catalog), ("schema_name", schema)],
            like=("name", like) if like is not None else None,
        )
        limit_node = expression.args.get("limit")
        limit_sql = f" {limit_node.sql(dialect='duckdb')}" if isinstance(limit_node, Expr) else ""
        view_name = f"_fs_show_{show.lower().replace(' ', '_')}"
        return ShowQuery(
            sql=f"SELECT {columns_clause} FROM _fs_global._fs_information_schema.{view_name}{where_sql}{limit_sql}",
            params=tuple(params),
        )

    raise NotImplementedError(expression.sql(dialect="snowflake"))


_SQL_DESCRIBE_TABLE = Template(
    f"""
SELECT
    column_name AS "name",
    CASE WHEN data_type = 'NUMBER' THEN 'NUMBER(' || numeric_precision || ',' || numeric_scale || ')'
         WHEN data_type = 'TEXT' THEN 'VARCHAR(' || coalesce(character_maximum_length,16777216)  || ')'
         WHEN data_type = 'TIMESTAMP_NTZ' THEN 'TIMESTAMP_NTZ(9)'
         WHEN data_type = 'TIMESTAMP_TZ' THEN 'TIMESTAMP_TZ(9)'
         WHEN data_type = 'TIME' THEN 'TIME(9)'
         WHEN data_type = 'BINARY' THEN 'BINARY(8388608)'
        ELSE data_type END AS "type",
    'COLUMN' AS "kind",
    CASE WHEN is_nullable = 'YES' THEN 'Y' ELSE 'N' END AS "null?",
    column_default AS "default",
    CASE WHEN c.pk THEN 'Y' ELSE 'N' END AS "primary key",
    CASE WHEN c.uq THEN 'Y' ELSE 'N' END AS "unique key",
    NULL::VARCHAR AS "check",
    NULL::VARCHAR AS "expression",
    NULL::VARCHAR AS "comment",
    NULL::VARCHAR AS "policy name",
    NULL::JSON AS "privacy domain",
FROM ${{source}}
LEFT JOIN (
    SELECT
        {sql_decode("col")} AS col,
        bool_or(constraint_type = 'PRIMARY KEY') AS pk,
        bool_or(constraint_type = 'UNIQUE') AS uq
    FROM ${{constraint_source}}, UNNEST(constraint_column_names) AS u(col)
    WHERE ${{constraint_where}}
    GROUP BY col
) c ON c.col = column_name
WHERE table_catalog = ${{catalog}} AND table_schema = ${{schema}} AND table_name = ${{table}}
ORDER BY ordinal_position
"""
)

_SQL_DESCRIBE_INFO_SCHEMA = Template(
    """
SELECT
    column_name AS "name",
    column_type as "type",
    'COLUMN' AS "kind",
    CASE WHEN "null" = 'YES' THEN 'Y' ELSE 'N' END AS "null?",
    NULL::VARCHAR AS "default",
    'N' AS "primary key",
    'N' AS "unique key",
    NULL::VARCHAR AS "check",
    NULL::VARCHAR AS "expression",
    NULL::VARCHAR AS "comment",
    NULL::VARCHAR AS "policy name",
    NULL::JSON AS "privacy domain",
FROM (DESCRIBE ${view})
"""
)


def describe_table_sql(
    catalog: str | None,
    schema: str | None,
    table: str,
    *,
    source: str = "_fs_information_schema._fs_columns",
    constraint_source: str = "_fs_global._fs_information_schema._fs_constraints",
    constraint_where: str | None = None,
) -> str:
    """Build Snowflake-compatible DESCRIBE TABLE/VIEW SQL."""
    if constraint_where is None:
        c_cat = exp.Literal.string(catalog or "").sql(dialect="duckdb")
        c_sch = exp.Literal.string(schema or "").sql(dialect="duckdb")
        c_tbl = exp.Literal.string(table).sql(dialect="duckdb")
        constraint_where = f"database_name = {c_cat} AND schema_name = {c_sch} AND table_name = {c_tbl}"
    return _SQL_DESCRIBE_TABLE.substitute(
        source=source,
        constraint_source=constraint_source,
        constraint_where=constraint_where,
        catalog=exp.Literal.string(decode_ident(catalog or "")).sql(dialect="duckdb"),
        schema=exp.Literal.string(decode_ident(schema or "")).sql(dialect="duckdb"),
        table=exp.Literal.string(decode_ident(table)).sql(dialect="duckdb"),
    )


def describe_info_schema_sql(schema: str, view_name: str) -> str:
    """Build DESCRIBE SQL for an INFORMATION_SCHEMA view."""
    return _SQL_DESCRIBE_INFO_SCHEMA.substitute(view=f"{schema}.{view_name}")
