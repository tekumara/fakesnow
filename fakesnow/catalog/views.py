"""DDL for global and per-database Snowflake INFORMATION_SCHEMA and SHOW metadata views."""

from __future__ import annotations

from collections.abc import Sequence

from fakesnow.backend import encode_ident, sql_decode
from fakesnow.types import (
    DEFAULT_BINARY_LENGTH,
    DEFAULT_TIME_SCALE,
    DEFAULT_VARCHAR_LENGTH,
    MAX_VARCHAR_OCTET_LENGTH,
)

_TEMPORAL_DUCKDB_SQL = (
    "'TIME', 'TIME_NS', 'TIMESTAMP', 'TIMESTAMP_S', 'TIMESTAMP_MS', 'TIMESTAMP_NS', 'TIMESTAMP WITH TIME ZONE'"
)


def column_catalog_projection_sql(
    *,
    table_catalog: str,
    table_schema: str,
    table_name: str,
) -> str:
    """Shared internal column catalog projection backing INFORMATION_SCHEMA.COLUMNS, SHOW COLUMNS, and DESCRIBE."""
    return f"""    {sql_decode(table_catalog)} AS TABLE_CATALOG,
    {sql_decode(table_schema)} AS TABLE_SCHEMA,
    {sql_decode(table_name)} AS TABLE_NAME,
    {sql_decode("columns.column_name")} AS COLUMN_NAME,
    columns.ordinal_position AS ORDINAL_POSITION,
    columns.column_default AS COLUMN_DEFAULT,
    columns.is_nullable AS IS_NULLABLE,
    COALESCE(
        ext.data_type,
        CASE
            WHEN starts_with(columns.data_type, 'DECIMAL') OR columns.data_type = 'BIGINT' THEN 'NUMBER'
            WHEN columns.data_type = 'VARCHAR' THEN 'TEXT'
            WHEN columns.data_type = 'DOUBLE' THEN 'FLOAT'
            WHEN columns.data_type = 'BLOB' THEN 'BINARY'
            WHEN columns.data_type IN ('TIMESTAMP', 'TIMESTAMP_S', 'TIMESTAMP_MS', 'TIMESTAMP_NS') THEN 'TIMESTAMP_NTZ'
            WHEN columns.data_type = 'TIMESTAMP WITH TIME ZONE' THEN 'TIMESTAMP_LTZ'
            WHEN columns.data_type IN ('TIME', 'TIME_NS') THEN 'TIME'
            WHEN columns.data_type = 'JSON' THEN 'VARIANT'
            ELSE columns.data_type
        END
    ) AS DATA_TYPE,
    CASE
        WHEN columns.data_type = 'VARCHAR' THEN COALESCE(ext.length, {DEFAULT_VARCHAR_LENGTH})
    END AS CHARACTER_MAXIMUM_LENGTH,
    CASE
        WHEN columns.data_type = 'VARCHAR' THEN
            LEAST(COALESCE(ext.length, {DEFAULT_VARCHAR_LENGTH})::BIGINT * 4, {MAX_VARCHAR_OCTET_LENGTH})::INTEGER
    END AS CHARACTER_OCTET_LENGTH,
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
    CASE
        WHEN columns.data_type IN ({_TEMPORAL_DUCKDB_SQL}) THEN COALESCE(ext.scale, {DEFAULT_TIME_SCALE})
    END AS DATETIME_PRECISION,
    columns.collation_name AS COLLATION_NAME,
    columns.is_identity AS IS_IDENTITY,
    columns.identity_generation AS IDENTITY_GENERATION,
    columns.identity_cycle AS IDENTITY_CYCLE,
    ddb_columns.comment AS COMMENT,
    NULL::VARCHAR AS IDENTITY_START,
    NULL::VARCHAR AS IDENTITY_INCREMENT,
    NULL::VARCHAR AS IDENTITY_ORDERED,
    NULL::VARCHAR AS DATA_TYPE_ALIAS,
    ext.length AS _FS_LENGTH,
    ext.is_fixed AS _FS_IS_FIXED"""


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


def per_db_init_sql(logical_db: str) -> str:
    """Return DDL creating per-database _fs_information_schema views and tables."""
    enc_catalog = encode_ident(logical_db)
    ident_catalog = enc_catalog.replace('"', '""')
    catalog_lit = enc_catalog.replace("'", "''")
    decoded_catalog = logical_db.replace("'", "''")
    tables_proj = tables_projection_sql(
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
    return f"""
create schema if not exists "{ident_catalog}"._fs_information_schema;

create view if not exists "{ident_catalog}"._fs_information_schema._fs_columns AS
select * from _fs_global._fs_information_schema._fs_columns where table_catalog = '{decoded_catalog}';

create view if not exists "{ident_catalog}"._fs_information_schema._fs_databases AS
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
  and schema_name = 'main';

create view if not exists "{ident_catalog}"._fs_information_schema._fs_tables AS
select
{tables_proj}
from duckdb_tables tables
where tables.database_name = '{catalog_lit}'
  and tables.schema_name != '_fs_information_schema';

create view if not exists "{ident_catalog}"._fs_information_schema._fs_schemata AS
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
where catalog_name = '{catalog_lit}'
  and schema_name not in ('main', 'pg_catalog');

create view if not exists "{ident_catalog}"._fs_information_schema._fs_views AS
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
where database_name = '{catalog_lit}'
  and schema_name != '_fs_information_schema';

create table if not exists "{ident_catalog}"._fs_information_schema._fs_load_history (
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
);

create table if not exists "{ident_catalog}"._fs_information_schema._fs_columns_ext (
    table_schema varchar,
    table_name varchar,
    column_name varchar,
    data_type varchar,
    length integer,
    scale integer,
    is_fixed boolean,
    PRIMARY KEY(table_schema, table_name, column_name)
);
"""


def global_columns_ext_view_sql(encoded_databases: Sequence[str] = ()) -> str:
    """Build CREATE OR REPLACE VIEW DDL uniting all attached per-database _fs_columns_ext tables."""
    if not encoded_databases:
        body = (
            "SELECT NULL::VARCHAR AS table_catalog, NULL::VARCHAR AS table_schema, NULL::VARCHAR AS table_name, "
            "NULL::VARCHAR AS column_name, NULL::VARCHAR AS data_type, NULL::INTEGER AS length, "
            "NULL::INTEGER AS scale, NULL::BOOLEAN AS is_fixed WHERE FALSE"
        )
    else:
        selects = []
        for enc_db in encoded_databases:
            ident_db = enc_db.replace('"', '""')
            lit_db = enc_db.replace("'", "''")
            selects.append(
                f"SELECT '{lit_db}' AS table_catalog, table_schema, table_name, column_name, "
                f"data_type, length, scale, is_fixed "
                f'FROM "{ident_db}"._fs_information_schema._fs_columns_ext'
            )
        body = "\nUNION ALL\n".join(selects)
    return f"CREATE OR REPLACE VIEW _fs_global._fs_information_schema._fs_columns_ext AS\n{body};"


def global_init_sql() -> str:
    """Return DDL creating all global metadata tables and SHOW views."""
    catalog_proj = column_catalog_projection_sql(
        table_catalog="columns.table_catalog",
        table_schema="columns.table_schema",
        table_name="columns.table_name",
    )
    return f"""
    create schema if not exists _fs_global._fs_information_schema;

    -- Single-source-of-truth view over attached per-database _fs_columns_ext tables (refreshed on database attach).
    {global_columns_ext_view_sql()}

    -- Snowflake records PRIMARY KEY and UNIQUE constraints on standard tables without enforcing them, so
    -- fakesnow keeps declared constraints here instead of handing them to duckdb, which would enforce them.
    create table if not exists _fs_global._fs_information_schema._fs_constraints (
    database_name varchar,
    schema_name varchar,
    table_name varchar,
    constraint_type varchar,
    constraint_column_names varchar[],
    constraint_name varchar
    );

    -- Internal unified column metadata view backing INFORMATION_SCHEMA.COLUMNS, SHOW COLUMNS, and DESCRIBE.
    -- Snowflake integers are 38 digits, base 10. See https://docs.snowflake.com/en/sql-reference/data-types-numeric
    create view if not exists _fs_global._fs_information_schema._fs_column_catalog AS
    select
    {catalog_proj}
    from system.information_schema.columns columns
    left join _fs_global._fs_information_schema._fs_columns_ext ext
      on ext.table_catalog = columns.table_catalog
     AND ext.table_schema = columns.table_schema
     AND ext.table_name = columns.table_name
     AND ext.column_name = columns.column_name
    LEFT JOIN duckdb_columns ddb_columns
      ON ddb_columns.database_name = columns.table_catalog
     AND ddb_columns.schema_name = columns.table_schema
     AND ddb_columns.table_name = columns.table_name
     AND ddb_columns.column_name = columns.column_name
    where columns.table_schema != '_fs_information_schema'
      and columns.table_catalog != 'temp';

    create view if not exists _fs_global._fs_information_schema._fs_columns AS
    select * exclude (_fs_length, _fs_is_fixed) from _fs_global._fs_information_schema._fs_column_catalog;

    -- Replicates the output structure of https://docs.snowflake.com/en/sql-reference/sql/show-users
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
    );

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
    case when ddb_tables.has_primary_key then 'Y' else 'N' end as is_hybrid,
    'N' as is_dynamic,
    'N' as is_iceberg
    from information_schema.tables tables
    left join duckdb_tables ddb_tables
      on ddb_tables.database_name = tables.table_catalog
     and ddb_tables.schema_name = tables.table_schema
     and ddb_tables.table_name = tables.table_name
    where not (tables.table_schema == '_fs_information_schema')
      and tables.table_catalog != 'temp';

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
    -- only hybrid tables keep a duckdb primary key, and Snowflake requires one on every hybrid table
    case when has_primary_key then 'Y' else 'N' end as is_hybrid,
    'N' as is_iceberg,
    'N' as is_dynamic,
    'N' as is_immutable
    from duckdb_tables
    where not (schema_name == '_fs_information_schema')
    and not temporary;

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
      and not table_schema in ('main', '_fs_information_schema');

    create view if not exists _fs_global._fs_information_schema._fs_show_columns as
    SELECT
    table_name as "table_name",
    table_schema as "schema_name",
    column_name as "column_name",
    CASE
        WHEN data_type = 'NUMBER' THEN
            '{{"type":"FIXED","precision":' || numeric_precision || ',"scale":' ||
            numeric_scale || ',"nullable":' || nullable || '}}'
        WHEN data_type = 'TEXT' THEN
            '{{"type":"TEXT","length":' || character_maximum_length || ',"byteLength":' ||
            character_octet_length || ',"nullable":' || nullable || ',"fixed":false}}'
        WHEN data_type in ('TIMESTAMP_NTZ','TIMESTAMP_LTZ','TIMESTAMP_TZ','TIME') THEN
            '{{"type":"' || data_type || '","precision":0,"scale":' ||
            datetime_precision || ',"nullable":' || nullable || '}}'
        WHEN data_type = 'FLOAT' THEN '{{"type":"REAL","nullable":' || nullable || '}}'
        WHEN data_type = 'BINARY' THEN
            '{{"type":"BINARY","length":' || coalesce(_fs_length, {DEFAULT_BINARY_LENGTH}) || ',"byteLength":' ||
            coalesce(_fs_length, {DEFAULT_BINARY_LENGTH}) || ',"nullable":' || nullable || ',"fixed":' ||
            coalesce(_fs_is_fixed, true) || '}}'
        ELSE '{{"type":"' || data_type || '","nullable":' || nullable || '}}'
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
    SELECT
        *,
        CASE WHEN is_nullable = 'YES' THEN 'true' ELSE 'false' END AS nullable
    FROM _fs_global._fs_information_schema._fs_column_catalog
    )
    ORDER BY table_catalog, table_schema, table_name, ordinal_position;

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
    WHERE database_name NOT IN ('memory', '_fs_global');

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
    order by database_name, schema_name, name;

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

    create view if not exists _fs_global._fs_information_schema._fs_show_schemas as
    select
    to_timestamp(0)::timestamptz as 'created_on',
    case
        when schema_name = '_fs_information_schema' then 'INFORMATION_SCHEMA'
        else {sql_decode("schema_name")}
    end as 'name',
    NULL as 'kind',
    {sql_decode("catalog_name")} as 'database_name',
    NULL as 'schema_name'
    from information_schema.schemata
    where not catalog_name in ('memory', 'system', 'temp', '_fs_global')
      and not schema_name in ('main', 'pg_catalog')
    order by database_name, name;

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
      and not schema_name in ('main', '_fs_information_schema');
    """
