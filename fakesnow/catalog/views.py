"""DDL for global and per-database Snowflake INFORMATION_SCHEMA and SHOW metadata views."""

from __future__ import annotations

from string import Template

from fakesnow.backend import encode_ident, sql_decode

SQL_CREATE_GLOBAL_FS_INFORMATION_SCHEMA = """
create schema if not exists _fs_global._fs_information_schema
"""

# Use ext prefix in columns to disambiguate when joining with information_schema.columns.
SQL_CREATE_GLOBAL_INFORMATION_SCHEMA_COLUMNS_EXT = """
create table if not exists _fs_global._fs_information_schema._fs_columns_ext (
    ext_table_catalog varchar,
    ext_table_schema varchar,
    ext_table_name varchar,
    ext_column_name varchar,
    ext_character_maximum_length integer,
    ext_character_octet_length integer,
    PRIMARY KEY(ext_table_catalog, ext_table_schema, ext_table_name, ext_column_name)
)
"""

# Snowflake records PRIMARY KEY and UNIQUE constraints on standard tables without enforcing them, so
# fakesnow keeps declared constraints here instead of handing them to duckdb, which would enforce them
SQL_CREATE_GLOBAL_INFORMATION_SCHEMA_CONSTRAINTS = """
create table if not exists _fs_global._fs_information_schema._fs_constraints (
    database_name varchar,
    schema_name varchar,
    table_name varchar,
    constraint_type varchar,
    constraint_column_names varchar[]
)
"""

# Replicates the output structure of https://docs.snowflake.com/en/sql-reference/sql/show-users
SQL_CREATE_GLOBAL_INFORMATION_SCHEMA_USERS_TABLE = """
create table if not exists _fs_global._fs_information_schema._fs_users (
    name varchar,
    created_on TIMESTAMPTZ,
    login_name varchar,
    display_name varchar,
    first_name varchar,
    last_name varchar,
    email varchar,
    mins_to_unlock varchar,
    days_to_expiry varchar,
    comment varchar,
    disabled varchar,
    must_change_password varchar,
    snowflake_lock varchar,
    default_warehouse varchar,
    default_namespace varchar,
    default_role varchar,
    default_secondary_roles varchar,
    ext_authn_duo varchar,
    ext_authn_uid varchar,
    mins_to_bypass_mfa varchar,
    owner varchar,
    last_success_login TIMESTAMPTZ,
    expires_at_time TIMESTAMPTZ,
    locked_until_time TIMESTAMPTZ,
    has_password varchar,
    has_rsa_public_key varchar,
)
"""

SQL_CREATE_GLOBAL_INFORMATION_SCHEMA_STAGES_TABLE = """
CREATE TABLE IF NOT EXISTS _fs_global._fs_information_schema._fs_stages (
    created_on TIMESTAMPTZ,
    name TEXT,
    database_name TEXT,
    schema_name TEXT,
    url TEXT,
    has_credentials TEXT,
    has_encryption_key TEXT,
    owner TEXT,
    comment TEXT,
    region TEXT,
    type TEXT,
    cloud TEXT,
    notification_channel TEXT,
    storage_integration TEXT,
    endpoint TEXT,
    owner_role_type TEXT,
    directory_enabled TEXT,
    PRIMARY KEY (database_name, schema_name, name)
);
"""

SQL_CREATE_GLOBAL_INFORMATION_SCHEMA_FILE_FORMATS_TABLE = """
CREATE TABLE IF NOT EXISTS _fs_global._fs_information_schema._fs_file_formats (
    created_on TIMESTAMPTZ,
    name TEXT,
    database_name TEXT,
    schema_name TEXT,
    type TEXT,
    options TEXT,
    comment TEXT DEFAULT '',
    PRIMARY KEY (database_name, schema_name, name)
);
"""


def columns_projection_sql(
    *,
    table_catalog: str,
    table_schema: str,
    table_name: str,
    char_max_length: str,
    char_octet_length: str,
) -> str:
    """Shared Snowflake INFORMATION_SCHEMA.COLUMNS SELECT projection for permanent and temp views."""
    return f"""    {sql_decode(table_catalog)} AS TABLE_CATALOG,
    {sql_decode(table_schema)} AS TABLE_SCHEMA,
    {sql_decode(table_name)} AS TABLE_NAME,
    {sql_decode("columns.column_name")} AS COLUMN_NAME,
    columns.ordinal_position AS ORDINAL_POSITION,
    columns.column_default AS COLUMN_DEFAULT,
    columns.is_nullable AS IS_NULLABLE,
    CASE
        WHEN starts_with(columns.data_type, 'DECIMAL') OR columns.data_type = 'BIGINT' THEN 'NUMBER'
        WHEN columns.data_type = 'VARCHAR' THEN 'TEXT'
        WHEN columns.data_type = 'DOUBLE' THEN 'FLOAT'
        WHEN columns.data_type = 'BLOB' THEN 'BINARY'
        WHEN columns.data_type = 'TIMESTAMP' THEN 'TIMESTAMP_NTZ'
        WHEN columns.data_type = 'TIMESTAMP WITH TIME ZONE' THEN 'TIMESTAMP_TZ'
        WHEN columns.data_type = 'JSON' THEN 'VARIANT'
        ELSE columns.data_type
    END AS DATA_TYPE,
    {char_max_length} AS CHARACTER_MAXIMUM_LENGTH,
    {char_octet_length} AS CHARACTER_OCTET_LENGTH,
    CASE
        WHEN columns.data_type = 'BIGINT' THEN 38
        WHEN columns.data_type = 'DOUBLE' THEN NULL
        ELSE columns.numeric_precision
    END AS NUMERIC_PRECISION,
    CASE
        WHEN columns.data_type = 'BIGINT' THEN 10
        WHEN columns.data_type = 'DOUBLE' THEN NULL
        ELSE columns.numeric_precision_radix
    END AS NUMERIC_PRECISION_RADIX,
    CASE
        WHEN columns.data_type = 'DOUBLE' THEN NULL
        ELSE columns.numeric_scale
    END AS NUMERIC_SCALE,
    columns.collation_name AS COLLATION_NAME,
    columns.is_identity AS IS_IDENTITY,
    columns.identity_generation AS IDENTITY_GENERATION,
    columns.identity_cycle AS IDENTITY_CYCLE,
    ddb_columns.comment AS COMMENT,
    NULL::VARCHAR AS IDENTITY_START,
    NULL::VARCHAR AS IDENTITY_INCREMENT,
    NULL::VARCHAR AS IDENTITY_ORDERED,
    NULL::VARCHAR AS DATA_TYPE_ALIAS"""


def tables_projection_sql(
    *,
    table_catalog: str,
    table_schema: str,
    table_name: str,
    table_type: str,
    row_count: str,
    created: str,
    last_altered: str,
    comment: str,
    is_temporary: str,
) -> str:
    """Shared Snowflake INFORMATION_SCHEMA.TABLES SELECT projection for permanent and temp views."""
    return f"""    {sql_decode(table_catalog)} AS "TABLE_CATALOG",
    {sql_decode(table_schema)} AS "TABLE_SCHEMA",
    {sql_decode(table_name)} AS "TABLE_NAME",
    'SYSADMIN' AS "TABLE_OWNER",
    {table_type} AS "TABLE_TYPE",
    'NO' AS "IS_TRANSIENT",
    NULL::VARCHAR AS "CLUSTERING_KEY",
    {row_count} AS "ROW_COUNT",
    0 AS "BYTES",
    1 AS "RETENTION_TIME",
    NULL::VARCHAR AS "SELF_REFERENCING_COLUMN_NAME",
    NULL::VARCHAR AS "REFERENCE_GENERATION",
    NULL::VARCHAR AS "USER_DEFINED_TYPE_CATALOG",
    NULL::VARCHAR AS "USER_DEFINED_TYPE_SCHEMA",
    NULL::VARCHAR AS "USER_DEFINED_TYPE_NAME",
    'YES' AS "IS_INSERTABLE_INTO",
    'YES' AS "IS_TYPED",
    NULL::VARCHAR AS "COMMIT_ACTION",
    {created} AS "CREATED",
    {last_altered} AS "LAST_ALTERED",
    {last_altered} AS "LAST_DDL",
    'SYSADMIN' AS "LAST_DDL_BY",
    'NO' AS "AUTO_CLUSTERING_ON",
    {comment} AS "COMMENT",
    {is_temporary} AS "IS_TEMPORARY",
    'NO' AS "IS_ICEBERG",
    'NO' AS "IS_DYNAMIC",
    'NO' AS "IS_IMMUTABLE",
    'NO' AS "IS_HYBRID\""""


# Snowflake integers are 38 digits, base 10. See https://docs.snowflake.com/en/sql-reference/data-types-numeric
SQL_CREATE_GLOBAL_INFORMATION_SCHEMA_COLUMNS_VIEW = f"""
create view if not exists _fs_global._fs_information_schema._fs_columns AS
select
{
    columns_projection_sql(
        table_catalog="columns.table_catalog",
        table_schema="columns.table_schema",
        table_name="columns.table_name",
        char_max_length="ext.ext_character_maximum_length",
        char_octet_length="ext.ext_character_octet_length",
    )
}
from system.information_schema.columns columns
left join _fs_global._fs_information_schema._fs_columns_ext ext
  on ext_table_catalog = columns.table_catalog
 AND ext_table_schema = columns.table_schema
 AND ext_table_name = columns.table_name
 AND ext_column_name = columns.column_name
LEFT JOIN duckdb_columns ddb_columns
  ON ddb_columns.database_name = columns.table_catalog
 AND ddb_columns.schema_name = columns.table_schema
 AND ddb_columns.table_name = columns.table_name
 AND ddb_columns.column_name = columns.column_name
where schema_name != '_fs_information_schema'
  and columns.table_catalog != 'temp'
"""

SQL_CREATE_VIEW_SHOW_COLUMNS = """
create view if not exists _fs_global._fs_information_schema._fs_show_columns as
SELECT
    table_name as "table_name",
    table_schema as "schema_name",
    column_name as "column_name",
    CASE
        WHEN data_type = 'NUMBER' THEN
            '{"type":"FIXED","precision":' || numeric_precision || ',"scale":' ||
            numeric_scale || ',"nullable":' || nullable || '}'
        WHEN data_type = 'TEXT' THEN
            '{"type":"TEXT","length":' || coalesce(character_maximum_length,16777216) || ',"byteLength":' ||
            coalesce(character_octet_length, 67108864) || ',"nullable":' || nullable || ',"fixed":false}'
        WHEN data_type in ('TIMESTAMP_NTZ','TIMESTAMP_TZ','TIME') THEN
            '{"type":"' || data_type || '","precision":0,"scale":9,"nullable":' || nullable || '}'
        WHEN data_type = 'FLOAT' THEN '{"type":"REAL","nullable":' || nullable || '}'
        WHEN data_type = 'BINARY' THEN
            '{"type":"BINARY","length":8388608,"byteLength":8388608,"nullable":' || nullable || ',"fixed":true}'
        ELSE '{"type":"' || data_type || '","nullable":' || nullable || '}'
    END as "data_type",
    CASE WHEN is_nullable = 'YES' THEN 'true' ELSE 'NOT_NULL' END as "null?",
    COALESCE(column_default, '') as "default",
    'COLUMN' as "kind",
    '' as "expression",
    COALESCE(comment, '') as "comment",
    table_catalog as "database_name",
    '' as "autoincrement",
    NULL as "schema_evolution_record"
FROM (
    SELECT *, CASE WHEN is_nullable = 'YES' THEN 'true' ELSE 'false' END AS nullable
    FROM _fs_global._fs_information_schema._fs_columns
)
ORDER BY table_catalog, table_schema, table_name, ordinal_position
"""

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
WHERE 0 = 1
"""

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
WHERE 0 = 1
"""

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

SQL_CREATE_VIEW_SHOW_OBJECTS = f"""
create view if not exists _fs_global._fs_information_schema._fs_show_objects as
select
    to_timestamp(0)::timestamptz as created_on,
    {sql_decode("tables.table_name")} as name,
    {sql_decode("tables.table_catalog")} as database_name,
    {sql_decode("tables.table_schema")} as schema_name,
    case when tables.table_type='BASE TABLE' then 'TABLE' else tables.table_type end as 'kind',
    coalesce(ddb_tables.comment, '') as comment,
    '' as cluster_by,
    0 as rows,
    0 as bytes,
    'SYSADMIN' as owner,
    1 as retention_time,
    'ROLE' as owner_role_type,
    'N' as is_hybrid,
    'N' as is_dynamic,
    'N' as is_iceberg
from information_schema.tables tables
left join duckdb_tables ddb_tables
  on ddb_tables.database_name = tables.table_catalog
 and ddb_tables.schema_name = tables.table_schema
 and ddb_tables.table_name = tables.table_name
where not (tables.table_schema == '_fs_information_schema')
  and tables.table_catalog != 'temp'
"""

SQL_CREATE_VIEW_SHOW_TABLES = f"""
create view if not exists _fs_global._fs_information_schema._fs_show_tables as
select
    to_timestamp(0)::timestamptz as created_on,
    {sql_decode("table_name")} as name,
    'TABLE' as kind,
    {sql_decode("database_name")} as database_name,
    {sql_decode("schema_name")} as schema_name,
    coalesce(comment, '') as comment,
    '' as cluster_by,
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
from duckdb_tables
where not (schema_name == '_fs_information_schema')
and not temporary
"""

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

_SQL_CREATE_FS_INFORMATION_SCHEMA = Template(
    """
create schema if not exists "${catalog}"._fs_information_schema
"""
)

_SQL_CREATE_INFORMATION_SCHEMA_COLUMNS_VIEW = Template(
    """
create view if not exists "${catalog}"._fs_information_schema._fs_columns AS
select * from _fs_global._fs_information_schema._fs_columns where table_catalog = '${decoded_catalog}'
"""
)

_SQL_CREATE_INFORMATION_SCHEMA_DATABASES_VIEW = Template(
    f"""
create view if not exists "${{catalog}}"._fs_information_schema._fs_databases AS
select
    {sql_decode("catalog_name")} as DATABASE_NAME,
    'SYSADMIN' as DATABASE_OWNER,
    'NO' as IS_TRANSIENT,
    null::VARCHAR as COMMENT,
    to_timestamp(0)::timestamptz as CREATED,
    to_timestamp(0)::timestamptz as LAST_ALTERED,
    1 as RETENTION_TIME,
    'STANDARD' as TYPE
from system.information_schema.schemata
where catalog_name not in ('memory', 'system', 'temp', '_fs_global')
  and schema_name = 'main'
"""
)

_SQL_CREATE_INFORMATION_SCHEMA_TABLES_VIEW = Template(
    f"""
create view if not exists "${{catalog}}"._fs_information_schema._fs_tables AS
select
{
        tables_projection_sql(
            table_catalog="tables.database_name",
            table_schema="tables.schema_name",
            table_name="tables.table_name",
            table_type="'BASE TABLE'",
            row_count="tables.estimated_size",
            created="to_timestamp(0)::timestamptz",
            last_altered="to_timestamp(0)::timestamptz",
            comment="tables.comment",
            is_temporary="'NO'",
        )
    }
from duckdb_tables tables
where tables.database_name = '${{catalog_lit}}'
  and tables.schema_name != '_fs_information_schema'
"""
)

_SQL_CREATE_INFORMATION_SCHEMA_SCHEMATA_VIEW = Template(
    f"""
create view if not exists "${{catalog}}"._fs_information_schema._fs_schemata AS
select
    {sql_decode("catalog_name")} as CATALOG_NAME,
    case
        when schema_name = '_fs_information_schema' then 'INFORMATION_SCHEMA'
        else {sql_decode("schema_name")}
    end as SCHEMA_NAME,
    'SYSADMIN' as SCHEMA_OWNER,
    'NO' as IS_TRANSIENT,
    'NO' as IS_MANAGED_ACCESS,
    1 as RETENTION_TIME,
    null::VARCHAR as DEFAULT_CHARACTER_SET_CATALOG,
    null::VARCHAR as DEFAULT_CHARACTER_SET_SCHEMA,
    null::VARCHAR as DEFAULT_CHARACTER_SET_NAME,
    null::VARCHAR as SQL_PATH,
    to_timestamp(0)::timestamptz as CREATED,
    to_timestamp(0)::timestamptz as LAST_ALTERED,
    null::VARCHAR as COMMENT,
    'UNSET' as REPLICABLE_WITH_FAILOVER_GROUPS,
    'ROLE' as OWNER_ROLE_TYPE
from system.information_schema.schemata
where catalog_name = '${{catalog_lit}}'
  and schema_name not in ('main', 'pg_catalog')
"""
)

_SQL_CREATE_INFORMATION_SCHEMA_VIEWS_VIEW = Template(
    f"""
create view if not exists "${{catalog}}"._fs_information_schema._fs_views AS
select
    {sql_decode("database_name")} as TABLE_CATALOG,
    {sql_decode("schema_name")} as TABLE_SCHEMA,
    {sql_decode("view_name")} as TABLE_NAME,
    'SYSADMIN' as TABLE_OWNER,
    {sql_decode("sql")} as VIEW_DEFINITION,
    'NONE' as CHECK_OPTION,
    'NO' as IS_UPDATABLE,
    'NO' as INSERTABLE_INTO,
    'NO' as IS_SECURE,
    to_timestamp(0)::timestamptz as CREATED,
    to_timestamp(0)::timestamptz as LAST_ALTERED,
    to_timestamp(0)::timestamptz as LAST_DDL,
    'SYSADMIN' as LAST_DDL_BY,
    null::VARCHAR as COMMENT
from duckdb_views
where database_name = '${{catalog_lit}}'
  and schema_name != '_fs_information_schema'
"""
)

_SQL_CREATE_LOAD_HISTORY_TABLE = Template(
    """
create table if not exists "${catalog}"._fs_information_schema._fs_load_history (
    SCHEMA_NAME VARCHAR,
    FILE_NAME VARCHAR,
    TABLE_NAME VARCHAR,
    LAST_LOAD_TIME TIMESTAMPTZ,
    STATUS VARCHAR,
    ROW_COUNT INTEGER,
    ROW_PARSED INTEGER,
    FIRST_ERROR_MESSAGE VARCHAR,
    FIRST_ERROR_LINE_NUMBER INTEGER,
    FIRST_ERROR_CHARACTER_POSITION INTEGER,
    FIRST_ERROR_COL_NAME VARCHAR,
    ERROR_COUNT INTEGER,
    ERROR_LIMIT INTEGER
)
"""
)


def per_db_init_sql(logical_db: str) -> str:
    """Return DDL creating per-database _fs_information_schema views and tables."""
    enc_catalog = encode_ident(logical_db)
    ident_catalog = enc_catalog.replace('"', '""')
    catalog_lit = enc_catalog.replace("'", "''")
    decoded_catalog = logical_db.replace("'", "''")
    cols_view = _SQL_CREATE_INFORMATION_SCHEMA_COLUMNS_VIEW.substitute(
        catalog=ident_catalog, decoded_catalog=decoded_catalog
    )
    return f"""
        {_SQL_CREATE_FS_INFORMATION_SCHEMA.substitute(catalog=ident_catalog)};
        {cols_view};
        {_SQL_CREATE_INFORMATION_SCHEMA_DATABASES_VIEW.substitute(catalog=ident_catalog)};
        {_SQL_CREATE_INFORMATION_SCHEMA_TABLES_VIEW.substitute(catalog=ident_catalog, catalog_lit=catalog_lit)};
        {_SQL_CREATE_INFORMATION_SCHEMA_SCHEMATA_VIEW.substitute(catalog=ident_catalog, catalog_lit=catalog_lit)};
        {_SQL_CREATE_INFORMATION_SCHEMA_VIEWS_VIEW.substitute(catalog=ident_catalog, catalog_lit=catalog_lit)};
        {_SQL_CREATE_LOAD_HISTORY_TABLE.substitute(catalog=ident_catalog)};
    """


def global_init_sql() -> str:
    """Return DDL creating all global metadata tables and SHOW views."""
    return f"""
        {SQL_CREATE_GLOBAL_FS_INFORMATION_SCHEMA};
        {SQL_CREATE_GLOBAL_INFORMATION_SCHEMA_COLUMNS_EXT};
        {SQL_CREATE_GLOBAL_INFORMATION_SCHEMA_CONSTRAINTS};
        {SQL_CREATE_GLOBAL_INFORMATION_SCHEMA_COLUMNS_VIEW};
        {SQL_CREATE_GLOBAL_INFORMATION_SCHEMA_USERS_TABLE};
        {SQL_CREATE_GLOBAL_INFORMATION_SCHEMA_STAGES_TABLE};
        {SQL_CREATE_GLOBAL_INFORMATION_SCHEMA_FILE_FORMATS_TABLE};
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
