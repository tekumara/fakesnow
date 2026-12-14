"""Info schema extension tables/views used for storing snowflake metadata not captured by duckdb."""

from __future__ import annotations

from string import Template

from fakesnow.expr import decode_ident, sql_decode

SQL_CREATE_GLOBAL_FS_INFORMATION_SCHEMA = """
create schema if not exists _fs_global._fs_information_schema
"""


# use ext prefix in columns to disambiguate when joining with information_schema.columns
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
    ext_table_catalog varchar,
    ext_table_schema varchar,
    ext_table_name varchar,
    ext_constraint_id varchar,
    ext_constraint_type varchar,
    ext_column_name varchar,
    ext_position integer,
    PRIMARY KEY(ext_table_catalog, ext_table_schema, ext_table_name, ext_constraint_id, ext_column_name)
)
"""

# flattened view of declared constraints, see https://docs.snowflake.com/en/sql-reference/sql/show-primary-keys
SQL_CREATE_GLOBAL_INFORMATION_SCHEMA_DECLARED_CONSTRAINTS_VIEW = """
create or replace view _fs_global._fs_information_schema._fs_declared_constraints AS
select
    ext_table_catalog as database_name,
    ext_table_schema as schema_name,
    ext_table_name as table_name,
    ext_column_name as column_name,
    ext_constraint_type as constraint_type,
    ext_position as key_sequence
from _fs_global._fs_information_schema._fs_constraints
"""

# replicates the output structure of https://docs.snowflake.com/en/sql-reference/sql/show-users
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


SQL_CREATE_FS_INFORMATION_SCHEMA = Template(
    """
create schema if not exists "${catalog}"._fs_information_schema
"""
)

SQL_CREATE_INFORMATION_SCHEMA_COLUMNS_VIEW = Template(
    """
create view if not exists "${catalog}"._fs_information_schema._fs_columns AS
select * from _fs_global._fs_information_schema._fs_columns where table_catalog = '${decoded_catalog}'
    """
)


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


# only include fields applicable to snowflake (as mentioned by describe table information_schema.columns)
# snowflake integers are 38 digits, base 10, See https://docs.snowflake.com/en/sql-reference/data-types-numeric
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


# replicates https://docs.snowflake.com/sql-reference/info-schema/databases
SQL_CREATE_INFORMATION_SCHEMA_DATABASES_VIEW = Template(
    f"""
create view if not exists "${{catalog}}"._fs_information_schema.databases AS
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

# replicates https://docs.snowflake.com/sql-reference/info-schema/tables
SQL_CREATE_INFORMATION_SCHEMA_TABLES_VIEW = Template(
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
where tables.database_name = '${{catalog}}'
  and tables.schema_name != '_fs_information_schema'
"""
)

# replicates https://docs.snowflake.com/sql-reference/info-schema/schemata
SQL_CREATE_INFORMATION_SCHEMA_SCHEMATA_VIEW = Template(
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
where catalog_name = '${{catalog}}'
  and schema_name not in ('main', 'pg_catalog')
"""
)

# replicates https://docs.snowflake.com/sql-reference/info-schema/views
SQL_CREATE_INFORMATION_SCHEMA_VIEWS_VIEW = Template(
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
where database_name = '${{catalog}}'
  and schema_name != '_fs_information_schema'
"""
)

SQL_CREATE_LOAD_HISTORY_TABLE = Template(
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


def per_db_creation_sql(catalog: str) -> str:
    decoded_catalog = decode_ident(catalog)
    return f"""
        {SQL_CREATE_FS_INFORMATION_SCHEMA.substitute(catalog=catalog)};
        {SQL_CREATE_INFORMATION_SCHEMA_COLUMNS_VIEW.substitute(catalog=catalog, decoded_catalog=decoded_catalog)};
        {SQL_CREATE_INFORMATION_SCHEMA_DATABASES_VIEW.substitute(catalog=catalog)};
        {SQL_CREATE_INFORMATION_SCHEMA_TABLES_VIEW.substitute(catalog=catalog)};
        {SQL_CREATE_INFORMATION_SCHEMA_SCHEMATA_VIEW.substitute(catalog=catalog)};
        {SQL_CREATE_INFORMATION_SCHEMA_VIEWS_VIEW.substitute(catalog=catalog)};
        {SQL_CREATE_LOAD_HISTORY_TABLE.substitute(catalog=catalog)};
    """


def fs_global_creation_sql() -> str:
    return f"""
        {SQL_CREATE_GLOBAL_FS_INFORMATION_SCHEMA};
        {SQL_CREATE_GLOBAL_INFORMATION_SCHEMA_COLUMNS_EXT};
        {SQL_CREATE_GLOBAL_INFORMATION_SCHEMA_CONSTRAINTS};
        {SQL_CREATE_GLOBAL_INFORMATION_SCHEMA_DECLARED_CONSTRAINTS_VIEW};
        {SQL_CREATE_GLOBAL_INFORMATION_SCHEMA_COLUMNS_VIEW};
        {SQL_CREATE_GLOBAL_INFORMATION_SCHEMA_USERS_TABLE};
        {SQL_CREATE_GLOBAL_INFORMATION_SCHEMA_STAGES_TABLE};
        {SQL_CREATE_GLOBAL_INFORMATION_SCHEMA_FILE_FORMATS_TABLE}
    """
