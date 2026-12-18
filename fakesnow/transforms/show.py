from __future__ import annotations

from typing import Literal

import snowflake.connector.errors
import sqlglot
from duckdb import DuckDBPyConnection
from sqlglot import Expr, TokenType, exp

from fakesnow.expr import decode_ident, sql_decode


def fs_global_creation_sql() -> str:
    return f"""
        {SQL_CREATE_VIEW_SHOW_OBJECTS};
        {SQL_CREATE_VIEW_SHOW_TABLES};
        {SQL_CREATE_VIEW_SHOW_VIEWS};
        {SQL_CREATE_VIEW_SHOW_COLUMNS};
        {SQL_CREATE_VIEW_SHOW_DATABASES};
        {SQL_CREATE_VIEW_SHOW_FILE_FORMATS};
        {SQL_CREATE_VIEW_SHOW_FUNCTIONS};
        {SQL_CREATE_VIEW_SHOW_SCHEMAS};
        {SQL_CREATE_VIEW_SHOW_PROCEDURES};
        {SQL_CREATE_VIEW_SHOW_SEQUENCES};
    """


# see https://docs.snowflake.com/en/sql-reference/sql/show-columns
SQL_CREATE_VIEW_SHOW_COLUMNS = """
create view if not exists _fs_global._fs_information_schema._fs_show_columns as
SELECT
    table_name as "table_name",
    table_schema as "schema_name",
    column_name as "column_name",
    CASE
        WHEN data_type = 'NUMBER' THEN
            '{"type":"FIXED","precision":' || numeric_precision || ',"scale":' || numeric_scale || ',"nullable":true}'
        WHEN data_type = 'TEXT' THEN
            '{"type":"TEXT","length":' || coalesce(character_maximum_length,16777216) || ',"byteLength":' ||
            coalesce(character_octet_length, 67108864) || ',"nullable":true,"fixed":false}'
        WHEN data_type in ('TIMESTAMP_NTZ','TIMESTAMP_TZ','TIME') THEN
            '{"type":"' || data_type || '","precision":0,"scale":9,"nullable":true}'
        WHEN data_type = 'FLOAT' THEN '{"type":"REAL","nullable":true}'
        WHEN data_type = 'BINARY' THEN
            '{"type":"BINARY","length":8388608,"byteLength":8388608,"nullable":true,"fixed":true}'
        ELSE '{"type":"' || data_type || '","nullable":true}'
    END as "data_type",
    CASE WHEN is_nullable = 'YES' THEN 'true' ELSE 'false' END as "null?",
    COALESCE(column_default, '') as "default",
    'COLUMN' as "kind",
    '' as "expression",
    COALESCE(comment, '') as "comment",
    table_catalog as "database_name",
    '' as "autoincrement",
    NULL as "schema_evolution_record"
FROM _fs_global._fs_information_schema._fs_columns
ORDER BY table_catalog, table_schema, table_name, ordinal_position
"""


def show_columns(expression: Expr, current_database: str | None, current_schema: str | None) -> Expr:
    """Transform SHOW COLUMNS to a query against the fs global information_schema columns table.

    See https://docs.snowflake.com/en/sql-reference/sql/show-columns
    """
    if not (isinstance(expression, exp.Show) and expression.name.upper() == "COLUMNS"):
        return expression

    scope_kind = expression.args.get("scope_kind")
    table = expression.find(exp.Table)

    if scope_kind == "DATABASE" and table:
        catalog = table.name
        schema = None
        table = None
    elif scope_kind == "SCHEMA" and table:
        catalog = table.db or current_database
        schema = table.name
        table = None
    elif scope_kind in ("TABLE", "VIEW") and table:
        catalog = table.catalog or current_database
        schema = table.db or current_schema
        table = table.name
    elif scope_kind == "ACCOUNT":
        # all columns
        catalog = None
        schema = None
        table = None
    elif not scope_kind:
        # no explicit scope - show current database and schema only
        catalog = current_database
        schema = current_schema
        table = None
    else:
        raise NotImplementedError(f"show_object_columns: {expression.sql(dialect='snowflake')}")

    where = ["1=1"]
    if catalog:
        where.append(f"database_name = '{decode_ident(catalog)}'")
    if schema:
        where.append(f"schema_name = '{decode_ident(schema)}'")
    if table:
        where.append(f"table_name = '{decode_ident(table)}'")
    where_clause = " AND ".join(where)

    query = f"""
    SELECT *
    FROM _fs_global._fs_information_schema._fs_show_columns
    WHERE {where_clause}
    """

    return sqlglot.parse_one(query, read="duckdb")


SQL_CREATE_VIEW_SHOW_DATABASES = f"""
create view if not exists _fs_global._fs_information_schema._fs_show_databases as
SELECT
    to_timestamp(0)::timestamptz as 'created_on',
    {sql_decode("database_name")} as 'name',
    'N' as 'is_default',
    'N' as 'is_current',
    '' as 'origin',
    'SYSADMIN' as 'owner',
    comment,
    '' as 'options',
    1 as 'retention_time',
    'STANDARD' as 'kind',
    NULL as 'budget',
    'ROLE' as 'owner_role_type',
    NULL as 'object_visibility'
FROM duckdb_databases
WHERE database_name NOT IN ('memory', '_fs_global')
"""


def show_databases(expression: Expr) -> Expr:
    """Transform SHOW DATABASES to a query against _fs_show_databases.

    See https://docs.snowflake.com/en/sql-reference/sql/show-databases
    """
    if isinstance(expression, exp.Show) and expression.name.upper() == "DATABASES":
        return sqlglot.parse_one("SELECT * FROM _fs_global._fs_information_schema._fs_show_databases", read="duckdb")

    return expression


# see https://docs.snowflake.com/en/sql-reference/sql/show-file-formats
SQL_CREATE_VIEW_SHOW_FILE_FORMATS = """
create view if not exists _fs_global._fs_information_schema._fs_show_file_formats as
select
    created_on,
    name,
    database_name,
    schema_name,
    type,
    'SYSADMIN' as owner,
    comment,
    options as format_options,
    'ROLE' as owner_role_type
from _fs_global._fs_information_schema._fs_file_formats
order by database_name, schema_name, name
"""


SQL_CREATE_VIEW_SHOW_FUNCTIONS = """
create view if not exists _fs_global._fs_information_schema._fs_show_functions as
SELECT
    '1970-01-01 00:00:00 UTC'::timestamptz as created_on,
    'SYSTIMESTAMP' as name,
    '' as schema_name,
    'Y' as is_builtin,
    'N' as is_aggregate,
    'N' as is_ansi,
    0 as min_num_arguments,
    0 as max_num_arguments,
    'SYSTIMESTAMP() RETURN TIMESTAMP_LTZ' as arguments,
    'Returns the current timestamp' as description,
    '' as catalog_name,
    'N' as is_table_function,
    'N' as valid_for_clustering,
    NULL as is_secure,
    '' as secrets,
    '' as external_access_integrations,
    'N' as is_external_function,
    'SQL' as language,
    'N' as is_memoizable,
    'N' as is_data_metric
WHERE 0 = 1;
"""


def show_functions(expression: Expr) -> Expr:
    """Transform SHOW FUNCTIONS / SHOW USER FUNCTIONS.

    See https://docs.snowflake.com/en/sql-reference/sql/show-functions
    See https://docs.snowflake.com/en/sql-reference/sql/show-user-functions
    """
    if isinstance(expression, exp.Show) and expression.name.upper() == "FUNCTIONS":
        return sqlglot.parse_one("SELECT * FROM _fs_global._fs_information_schema._fs_show_functions", read="duckdb")

    # sqlglot falls back to Command for SHOW USER FUNCTIONS
    if (
        isinstance(expression, exp.Command)
        and isinstance(expression.this, str)
        and expression.this.upper() == "SHOW"
        and isinstance(expression.expression, str)
        and expression.expression.upper().lstrip().startswith("USER FUNCTIONS")
    ):
        return sqlglot.parse_one("SELECT * FROM _fs_global._fs_information_schema._fs_show_functions", read="duckdb")

    return expression


def show_keys(
    expression: Expr,
    current_database: str | None,
    *,
    kind: Literal["PRIMARY", "UNIQUE", "FOREIGN"],
) -> Expr:
    """Transform SHOW <kind> KEYS to a query against the duckdb_constraints meta-table.

    https://docs.snowflake.com/en/sql-reference/sql/show-primary-keys
    """
    snowflake_kind = kind
    if kind == "FOREIGN":
        snowflake_kind = "IMPORTED"

    if isinstance(expression, exp.Show) and expression.name.upper() == f"{snowflake_kind} KEYS":
        scope_kind = expression.args.get("scope_kind")
        database_filter = (
            f"AND database_name = '{current_database}'" if current_database and scope_kind != "ACCOUNT" else ""
        )

        pkey_name = f"LOWER({sql_decode('''CONCAT(database_name, '_', schema_name, '_', table_name, '_pkey')''')})"

        if kind == "FOREIGN":
            statement = f"""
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
                FROM duckdb_constraints
                WHERE constraint_type = 'PRIMARY KEY'
                  {database_filter}
                  AND table_name NOT LIKE '_fs_%'
                """
        else:
            statement = f"""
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
                FROM duckdb_constraints
                WHERE constraint_type = '{kind} KEY'
                  {database_filter}
                  AND table_name NOT LIKE '_fs_%'
                """

        if scope_kind:
            table = expression.args["scope"]

            if scope_kind == "ACCOUNT":
                pass
            elif scope_kind == "SCHEMA":
                db = table and table.db
                schema = table and table.name
                if db:
                    statement += f"AND database_name = '{db}' "

                if schema:
                    statement += f"AND schema_name = '{schema}' "
            elif scope_kind == "TABLE":
                if not table:
                    raise ValueError(f"SHOW PRIMARY KEYS with {scope_kind} scope requires a table")

                statement += f"AND table_name = '{table.name}' "
            else:
                raise NotImplementedError(f"SHOW PRIMARY KEYS with {scope_kind}")
        return sqlglot.parse_one(statement)
    return expression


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


def show_indexes(expression: Expr, current_database: str | None, duck_conn: DuckDBPyConnection) -> Expr:
    """Transform SHOW [TERSE] INDEXES for standard tables to a zero-row query with Snowflake's schema.

    Standard tables have no indexes unless created explicitly via CREATE INDEX; constraints do not
    produce rows here. Target validation matches live Snowflake errors for missing scopes or tables.

    See https://docs.snowflake.com/en/sql-reference/sql/show-indexes
    """
    if not (isinstance(expression, exp.Show) and expression.name.upper() == "INDEXES"):
        return expression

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
            query = "SELECT 1 FROM _fs_global._fs_information_schema._fs_show_databases WHERE name = ? LIMIT 1"
            params = None if table_expr.db else [decode_ident(table_expr.name)]
        else:
            db = table_expr.db or current_database
            schema = "information_schema" if table_expr.name == "INFORMATION_SCHEMA" else decode_ident(table_expr.name)
            query = (
                "SELECT 1 FROM _fs_global._fs_information_schema._fs_show_schemas "
                "WHERE database_name = ? AND name = ? LIMIT 1"
            )
            params = None if (table_expr.catalog or not db) else [decode_ident(db), schema]
        with duck_conn.cursor() as cur:
            if not params or not cur.execute(query, params).fetchone():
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
    select = sqlglot.parse_one(sql, read="duckdb")
    if table:
        assert isinstance(select, exp.Select)
        select = select.from_(table.copy())
    return select


SQL_CREATE_VIEW_SHOW_PROCEDURES = """
create view if not exists _fs_global._fs_information_schema._fs_show_procedures as
SELECT
    '2012-08-01 07:00:00 UTC'::timestamptz as 'created_on',
    'SYSTEM$CLASSIFY' as 'name',
    '' as 'schema_name',
    'Y' as 'is_builtin',
    'N' as 'is_aggregate',
    'N' as 'is_ansi',
    2 as 'min_num_arguments',
    2 as 'max_num_arguments',
    'SYSTEM$CLASSIFY(VARCHAR, OBJECT) RETURN OBJECT' as 'arguments',
    'classify stored proc' as 'description',
    '' as 'catalog_name',
    'N' as 'is_table_function',
    'N' as 'valid_for_clustering',
    NULL as 'is_secure',
    '' as 'secrets',
    '' as 'external_access_integrations',
WHERE 0 = 1;
"""


def show_parameters(expression: Expr) -> Expr:
    """Transform SHOW PARAMETERS.

    Only session scope (the default, IN SESSION, or FOR SESSION) is supported.

    See https://docs.snowflake.com/en/sql-reference/sql/show-parameters
    """
    if not (
        isinstance(expression, exp.Command)
        and isinstance(expression.this, str)
        and expression.this.upper() == "SHOW"
        and isinstance(expression.expression, str)
    ):
        return expression

    # SQLGlot parses SHOW PARAMETERS as a Command. Tokenize its text to handle comments and string escaping.
    tokens = sqlglot.tokenize(expression.expression, read="snowflake")
    if not tokens or tokens[0].token_type != TokenType.VAR or tokens[0].text.upper() != "PARAMETERS":
        return expression

    tokens = tokens[1:]
    like = None
    if (
        len(tokens) >= 2
        and tokens[0].token_type == TokenType.LIKE
        and tokens[1].token_type in (TokenType.STRING, TokenType.RAW_STRING)
    ):
        like = exp.Literal.string(tokens[1].text)
        tokens = tokens[2:]
    if tokens and [t.token_type for t in tokens] not in (
        [TokenType.IN, TokenType.SESSION],
        [TokenType.FOR, TokenType.SESSION],
    ):
        raise NotImplementedError(expression.sql(dialect="snowflake"))

    # Only list supported parameters, so the reported values match behaviour.
    query = """
        SELECT * FROM (VALUES
            ('QUOTED_IDENTIFIERS_IGNORE_CASE', 'false', 'false', '',
             'If true, the case of quoted identifiers is ignored', 'BOOLEAN'),
            ('TIMEZONE', 'Etc/UTC', 'America/Los_Angeles', 'ACCOUNT', 'time zone', 'STRING')
        ) AS parameters("key", "value", "default", "level", "description", "type")
    """
    if like is not None:
        # Snowflake matches the pattern case-insensitively, with SQL wildcards.
        query += f' WHERE "key" ILIKE {like.sql(dialect="duckdb")}'

    return sqlglot.parse_one(query, read="duckdb")


def show_procedures(expression: Expr) -> Expr:
    """Transform SHOW PROCEDURES.

    See https://docs.snowflake.com/en/sql-reference/sql/show-procedures
    """
    if isinstance(expression, exp.Show) and expression.name.upper() == "PROCEDURES":
        return sqlglot.parse_one(
            "SELECT * FROM _fs_global._fs_information_schema._fs_show_procedures",
            read="duckdb",
        )

    return expression


# see https://docs.snowflake.com/en/sql-reference/sql/show-sequences
# Column names, order, and types match the Snowflake connector response.
SQL_CREATE_VIEW_SHOW_SEQUENCES = f"""
create view if not exists _fs_global._fs_information_schema._fs_show_sequences as
select
    {sql_decode("sequence_name")} as name,
    {sql_decode("database_name")} as database_name,
    {sql_decode("schema_name")} as schema_name,
    start_value as next_value,
    increment_by as interval,
    to_timestamp(0)::timestamptz as created_on,
    'SYSADMIN' as owner,
    coalesce(comment, '') as comment,
    'ROLE' as owner_role_type,
    'N' as ordered
from duckdb_sequences()
where not database_name in ('system', 'temp')
  and not schema_name in ('main', '_fs_information_schema')
"""


def show_sequences(expression: Expr, current_database: str | None, current_schema: str | None) -> Expr:
    """Transform SHOW SEQUENCES to a select from the fake _fs_show_sequences view.

    See https://docs.snowflake.com/en/sql-reference/sql/show-sequences
    """
    if not (isinstance(expression, exp.Show) and expression.name.upper() == "SEQUENCES"):
        return expression

    scope_kind = expression.args.get("scope_kind")
    table = expression.find(exp.Table)

    if scope_kind == "DATABASE":
        catalog = (table.name if table else None) or current_database
        schema = None
    elif scope_kind == "SCHEMA" and table:
        catalog = table.db or current_database
        schema = table.name
    elif scope_kind == "ACCOUNT":
        catalog = None
        schema = None
    else:
        # no explicit scope - show the current database and schema only
        catalog = current_database
        schema = current_schema

    where = ["1=1"]
    if catalog:
        where.append(f"database_name = '{decode_ident(catalog)}'")
    if schema:
        where.append(f"schema_name = '{decode_ident(schema)}'")

    query = f"""
        SELECT *
        from _fs_global._fs_information_schema._fs_show_sequences
        where {" AND ".join(where)}
    """

    return sqlglot.parse_one(query, read="duckdb")


SQL_CREATE_VIEW_SHOW_SCHEMAS = f"""
create view if not exists _fs_global._fs_information_schema._fs_show_schemas as
select
    to_timestamp(0)::timestamptz as 'created_on',
    case
        when schema_name = '_fs_information_schema' then 'information_schema'
        else {sql_decode("schema_name")}
    end as 'name',
    NULL as 'kind',
    {sql_decode("catalog_name")} as 'database_name',
    NULL as 'schema_name'
from information_schema.schemata
where not catalog_name in ('memory', 'system', 'temp', '_fs_global')
  and not schema_name in ('main', 'pg_catalog')
"""


def show_schemas(expression: Expr, current_database: str | None) -> Expr:
    """Transform SHOW SCHEMAS to a query against the _fs_show_schemas view.

    See https://docs.snowflake.com/en/sql-reference/sql/show-schemas
    """
    if isinstance(expression, exp.Show) and expression.name.upper() == "SCHEMAS":
        if (ident := expression.find(exp.Identifier)) and isinstance(ident.this, str):
            database = ident.this
        else:
            database = current_database

        where: list[str] = []
        if database:
            where.append(f"database_name = '{decode_ident(database)}'")
        if (like := expression.args.get("like")) and isinstance(like, Expr):
            where.append(f"name ilike {like.sql()}")

        query = "SELECT * FROM _fs_global._fs_information_schema._fs_show_schemas"
        if where:
            query += f" WHERE {' AND '.join(where)}"
        return sqlglot.parse_one(query, read="duckdb")

    return expression


def show_stages(expression: Expr, current_database: str | None, current_schema: str | None) -> Expr:
    """Transform SHOW STAGES to a select from the fake _fs_stages table."""
    if not (isinstance(expression, exp.Show) and expression.name.upper() == "STAGES"):
        return expression

    scope_kind = expression.args.get("scope_kind")
    table = expression.find(exp.Table)

    if scope_kind == "DATABASE":
        catalog = (table.name if table else None) or current_database
        schema = None
    elif scope_kind == "SCHEMA" and table:
        catalog = table.db or current_database
        schema = table.name
    elif scope_kind == "TABLE" and table:
        catalog = table.db or current_database
        assert isinstance(table.this, exp.Identifier)
        schema = table.this.this
    elif scope_kind == "ACCOUNT":
        # show all objects / tables in the account
        catalog = None
        schema = None
    else:
        # no explicit scope - show current database and schema only
        catalog = current_database
        schema = current_schema

    where = ["1=1"]
    if catalog:
        where.append(f"database_name = '{decode_ident(catalog)}'")
    if schema:
        where.append(f"schema_name = '{decode_ident(schema)}'")
    where_clause = " AND ".join(where)

    query = f"""
        SELECT *
        from _fs_global._fs_information_schema._fs_stages
        where {where_clause}
    """

    return sqlglot.parse_one(query, read="duckdb")


# see https://docs.snowflake.com/en/sql-reference/sql/show-objects
SQL_CREATE_VIEW_SHOW_OBJECTS = f"""
create view if not exists _fs_global._fs_information_schema._fs_show_objects as
select
    to_timestamp(0)::timestamptz as created_on,
    {sql_decode("table_name")} as name,
    {sql_decode("table_catalog")} as database_name,
    {sql_decode("table_schema")} as schema_name,
    case when table_type='BASE TABLE' then 'TABLE' else table_type end as 'kind',
    '' as comment,
    '' as cluster_by,
    -- TODO: implement rows and bytes as rows * 1024
    0 as rows,
    0 as bytes,
    'SYSADMIN' as owner,
    1 as retention_time,
    'ROLE' as owner_role_type,
    'N' as is_hybrid,
    'N' as is_dynamic,
    'N' as is_iceberg
from information_schema.tables
where not (table_schema == '_fs_information_schema')
  and table_catalog != 'temp'
"""

# see https://docs.snowflake.com/en/sql-reference/sql/show-tables
SQL_CREATE_VIEW_SHOW_TABLES = f"""
create view if not exists _fs_global._fs_information_schema._fs_show_tables as
select
    to_timestamp(0)::timestamptz as created_on,
    {sql_decode("table_name")} as name,
    'TABLE' as kind,
    {sql_decode("table_catalog")} as database_name,
    {sql_decode("table_schema")} as schema_name,
    '' as comment,
    '' as cluster_by,
    -- TODO: implement rows and bytes as rows * 1024
    0 as rows,
    0 as bytes,
    'SYSADMIN' as owner,
    1 as retention_time,
    'OFF' as automatic_clustering,
    'OFF' as change_tracking,
    'OFF' as search_optimization,
    null as search_optimization_progress,
    null as search_optimization_bytes,
    'N' as is_external,
    'N' as enable_schema_evolution,
    'ROLE' as owner_role_type,
    'N' as is_event,
    null as budget,
    'N' as is_hybrid,
    'N' as is_iceberg,
    'N' as is_dynamic,
    'N' as is_immutable
from information_schema.tables
where not (table_schema == '_fs_information_schema')
and table_type = 'BASE TABLE'
"""

# see https://docs.snowflake.com/en/sql-reference/sql/show-views
SQL_CREATE_VIEW_SHOW_VIEWS = f"""
create view if not exists _fs_global._fs_information_schema._fs_show_views as
select
    to_timestamp(0)::timestamptz as created_on,
    {sql_decode("table_name")} as name,
    '' as reserved,
    {sql_decode("table_catalog")} as database_name,
    {sql_decode("table_schema")} as schema_name,
    'SYSADMIN' as owner,
    '' as comment,
    {sql_decode("view_definition")} as text,
    false as is_secure,
    false as is_materialized,
    'ROLE' as owner_role_type,
    'OFF' as change_tracking
from information_schema.views
where not table_catalog in ('system')
  and not table_schema in ('main', '_fs_information_schema')
"""


def show_tables_etc(expression: Expr, current_database: str | None, current_schema: str | None) -> Expr:
    """Transform SHOW OBJECTS/TABLES/VIEWS/FILE FORMATS to a query against the _fs_information_schema views."""
    if not (
        isinstance(expression, exp.Show)
        and (show := expression.name.upper())
        and show in {"OBJECTS", "TABLES", "VIEWS", "FILE FORMATS"}
    ):
        return expression

    scope_kind = expression.args.get("scope_kind")
    table = expression.find(exp.Table)

    if scope_kind == "DATABASE":
        catalog = (table.name if table else None) or current_database
        schema = None
    elif scope_kind == "SCHEMA" and table:
        catalog = table.db or current_database
        schema = table.name
    elif scope_kind == "TABLE" and table and show == "FILE FORMATS":
        # sqlglot parses the optional SCHEMA keyword as a TABLE scope for file formats.
        catalog = table.db or current_database
        schema = table.name
    elif scope_kind == "ACCOUNT":
        # show all objects / tables in the account
        catalog = None
        schema = None
    else:
        # no explicit scope - show current database and schema only
        catalog = current_database
        schema = current_schema

    if expression.args["terse"] and show == "VIEWS":
        columns = ["created_on, name, 'VIEW' as kind, database_name, schema_name"]
    elif expression.args["terse"]:
        columns = ["created_on, name, kind, database_name, schema_name"]
    else:
        columns = ["*"]
    columns_clause = ", ".join(columns)

    where = ["1=1"]
    if catalog:
        where.append(f"database_name = '{decode_ident(catalog)}'")
    if schema:
        where.append(f"schema_name = '{decode_ident(schema)}'")
    if (like := expression.args.get("like")) and isinstance(like, Expr):
        where.append(f"name ilike {like.sql()}")
    where_clause = " AND ".join(where)

    limit = limit.sql() if (limit := expression.args.get("limit")) and isinstance(limit, Expr) else ""

    query = f"""
        SELECT {columns_clause}
        from _fs_global._fs_information_schema._fs_show_{show.lower().replace(" ", "_")}
        where {where_clause}
        {limit}
    """

    return sqlglot.parse_one(query, read="duckdb")


# The users table tracks more properties than SHOW USERS reports, so project its columns
# explicitly. has_password and has_rsa_public_key are derived rather than stored.
SQL_SHOW_USERS = """
SELECT
    name, created_on, login_name, display_name, first_name, last_name, email, mins_to_unlock,
    days_to_expiry, comment, disabled, must_change_password, snowflake_lock, default_warehouse,
    default_namespace, default_role, default_secondary_roles, ext_authn_duo, ext_authn_uid,
    mins_to_bypass_mfa, owner, last_success_login, expires_at_time, locked_until_time,
    case when password is null then 'false' else 'true' end as has_password,
    case when rsa_public_key is null and rsa_public_key_2 is null then 'false' else 'true' end
        as has_rsa_public_key,
FROM _fs_global._fs_information_schema._fs_users
"""


def show_users(expression: Expr) -> Expr:
    """Transform SHOW USERS to a query against the global database's information_schema._fs_users table.

    https://docs.snowflake.com/en/sql-reference/sql/show-users
    """
    if isinstance(expression, exp.Show) and expression.name.upper() == "USERS":
        return sqlglot.parse_one(SQL_SHOW_USERS, read="duckdb")

    return expression


# returns zero rows
SQL_SHOW_WAREHOUSES = """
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

    -- deprecated - these 5 cols are for internal use
    0 as actives,
    0 as pendings,
    0 as failed,
    0 as suspended,
    '123456789012' as uuid,

    'STANDARD' as scaling_policy,
    NULL as budget,
    'ROLE' as owner_role_type,
    NULL as resource_constraint;
"""


def show_warehouses(expression: Expr) -> Expr:
    """Transform SHOW WAREHOUSES.

    See https://docs.snowflake.com/en/sql-reference/sql/show-warehouses
    """
    if isinstance(expression, exp.Show) and expression.name.upper() == "WAREHOUSES":
        return sqlglot.parse_one(SQL_SHOW_WAREHOUSES, read="duckdb")

    return expression
