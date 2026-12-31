"""SHOW and DESCRIBE SQL builders using unified scope parsing and parameterized filters."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any, Literal

import snowflake.connector.errors
import sqlglot
from sqlglot import Expr, TokenType, exp

from fakesnow.backend import encode_ident, sql_decode
from fakesnow.catalog.store import PermanentTable, ResolvedTable, TableMetadataStore
from fakesnow.dialect import ident_logical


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
        if table is not None and (table.args.get("db") or table.args.get("catalog")):
            raise snowflake.connector.errors.ProgrammingError(
                msg="SQL compilation error:\nObject does not exist, or operation cannot be performed.",
                errno=2043,
                sqlstate="02000",
            )
        catalog = (ident_logical(table.this) if table else None) or current_database
        return catalog, None, None
    if scope_kind == "SCHEMA" or (table_is_schema and scope_kind == "TABLE"):
        if table:
            catalog = ident_logical(table.args.get("db")) or current_database
            schema = ident_logical(table.this)
            return catalog, schema, None
        return current_database, current_schema, None
    if allow_table and scope_kind in ("TABLE", "VIEW"):
        if not table:
            raise ValueError(f"SHOW {expression.name} with {scope_kind} scope requires a table")
        catalog = ident_logical(table.args.get("catalog")) or current_database
        schema = ident_logical(table.args.get("db")) or current_schema
        return catalog, schema, ident_logical(table.this)
    if expression.name.upper() == "SCHEMAS" and scope_kind == "TABLE":
        raise snowflake.connector.errors.ProgrammingError(
            msg="SQL compilation error:\nUnsupported statement type 'Cannot show objects of type SCHEMA in TABLE'.",
            errno=2041,
            sqlstate="42601",
        )
    if not scope_kind:
        return current_database, (current_schema if default_schema else None), None

    raise NotImplementedError(f"SHOW {expression.name} with scope {scope_kind}: {expression.sql(dialect='snowflake')}")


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

# a hybrid table lists the indexes for its primary and unique keys, with different columns to a standard table
_SHOW_HYBRID_INDEXES_SQL = f"""
    SELECT
        to_timestamp(0)::timestamptz AS created_on,
        constraint_name AS name,
        'Y' AS is_unique,
        {sql_decode("table_name")} AS "table",
        '[' || {sql_decode("array_to_string(constraint_column_names, ', ')")} || ']' AS columns,
        '[]' AS included_columns,
        {sql_decode("database_name")} AS database_name,
        {sql_decode("schema_name")} AS schema_name,
        'SYSADMIN' AS owner,
        'ACTIVE' AS status,
        '' AS status_info,
        'ROLE' AS owner_role_type
    FROM _fs_global._fs_information_schema._fs_constraints
    WHERE database_name = ? AND schema_name = ? AND table_name = ?
"""


def _take_show_param(
    client_params: Sequence[Any] | dict[Any, Any] | None,
    pos_index: int,
    name: str | None = None,
) -> Any:  # noqa: ANN401
    if isinstance(client_params, dict):
        if name is not None and name in client_params:
            return client_params[name]
        missing: str | int = name if name is not None else pos_index + 1
    elif isinstance(client_params, Sequence) and not isinstance(client_params, (str, bytes)):
        is_numeric = name is not None and name.isascii() and name.isdigit()
        index = int(name) - 1 if is_numeric else pos_index
        if 0 <= index < len(client_params):
            return client_params[index]
        missing = name if is_numeric else pos_index + 1
    else:
        missing = pos_index + 1
    raise snowflake.connector.errors.ProgrammingError(
        msg=f"Invalid Input Error: Values were not provided for the following parameters: {missing}",
        errno=2049,
        sqlstate="42601",
    )


def _extract_like_and_limit(
    expression: exp.Show,
    client_params: Sequence[Any] | dict[Any, Any] | None,
) -> tuple[tuple[str, Any] | None, str, list[Any]]:
    next_param = 0
    like_node = expression.args.get("like")
    like: tuple[str, Any] | None = None
    if isinstance(like_node, (exp.Literal, exp.RawString)):
        like = ("name", str(like_node.this))
    elif isinstance(like_node, exp.Placeholder):
        like = ("name", _take_show_param(client_params, next_param, like_node.name or None))
        next_param += 1

    limit_node = expression.args.get("limit")
    limit_sql = ""
    limit_params: list[Any] = []
    if isinstance(limit_node, Expr):
        limit_copy = limit_node.copy() if limit_node.find(exp.Placeholder) else limit_node
        for ph in limit_copy.find_all(exp.Placeholder, bfs=False):
            limit_params.append(_take_show_param(client_params, next_param, ph.name or None))
            next_param += 1
            ph.replace(exp.Placeholder())
        limit_sql = f" {limit_copy.sql(dialect='duckdb')}"
    return like, limit_sql, limit_params


def _show_parameters(
    expression: exp.Command,
    client_params: Sequence[Any] | dict[Any, Any] | None = None,
) -> ShowQuery:
    tokens = sqlglot.tokenize(str(expression.expression), read="snowflake")
    tokens = tokens[1:]
    like_params: tuple[Any, ...] = ()
    if len(tokens) >= 2 and tokens[0].token_type == TokenType.LIKE:
        if tokens[1].token_type in (TokenType.STRING, TokenType.RAW_STRING):
            like_params, tokens = (tokens[1].text,), tokens[2:]
        elif tokens[1].token_type == TokenType.PLACEHOLDER:
            like_params, tokens = (_take_show_param(client_params, 0),), tokens[2:]
        elif len(tokens) >= 3 and tokens[1].token_type == TokenType.COLON and tokens[2].token_type == TokenType.VAR:
            like_params, tokens = (_take_show_param(client_params, 0, tokens[2].text),), tokens[3:]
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
    return ShowQuery(sql=f'{sql} WHERE "key" ILIKE ?', params=like_params) if like_params else ShowQuery(sql=sql)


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
    declared_type = "UNIQUE" if kind == "UNIQUE" else "PRIMARY KEY"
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
        """
    else:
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
        """

    where_sql, params = _build_where(
        [
            ("constraint_type", declared_type),
            ("database_name", encode_ident(catalog) if catalog else None),
            ("schema_name", encode_ident(schema) if schema else None),
            ("table_name", encode_ident(table) if table else None),
        ]
    )
    return ShowQuery(sql=f"{select_sql}{where_sql}", params=tuple(params))


def _show_indexes(
    expression: exp.Show,
    current_database: str | None,
    store: TableMetadataStore,
    resolve_table: Callable[[exp.Table], ResolvedTable | None],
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
            db_name = None if table_expr.db else ident_logical(table_expr.this)
            ok = bool(db_name and store.show_database_exists(db_name))
        else:
            db = ident_logical(table_expr.args.get("db")) or current_database
            raw_schema = ident_logical(table_expr.this)
            schema = "information_schema" if raw_schema == "INFORMATION_SCHEMA" else raw_schema
            ok = bool(not table_expr.catalog and db and schema and store.show_schema_exists(db, schema))
        if not ok:
            raise snowflake.connector.errors.ProgrammingError(
                msg="SQL compilation error:\nObject does not exist, or operation cannot be performed.",
                errno=2043,
                sqlstate="02000",
            )

    table = table_expr if scope_kind == "TABLE" else None
    if table is not None and not expression.args.get("terse"):
        resolved = resolve_table(table)
        # hybrid tables can't be temporary, so temp shadowing skips the hybrid query
        if isinstance(resolved, PermanentTable) and store.has_enforced_constraints(resolved):
            params = (encode_ident(resolved.database), encode_ident(resolved.schema), encode_ident(resolved.table))
            return ShowQuery(sql=_SHOW_HYBRID_INDEXES_SQL, params=params)
    sql = (
        _SHOW_INDEXES_TERSE_SQL
        if expression.args.get("terse")
        else (_SHOW_INDEXES_IN_TABLE_SQL if table else _SHOW_INDEXES_SQL)
    )
    if table is not None:
        select = sqlglot.parse_one(sql, read="duckdb")
        assert isinstance(select, exp.Select)
        select = select.from_(table.copy())
        return ShowQuery(sql="", bind_expr=select)
    return ShowQuery(sql=sql)


# The users table tracks more properties than SHOW USERS reports, so project its columns
# explicitly. has_password and has_rsa_public_key are derived rather than stored.
_SQL_SHOW_USERS = """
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


_STATIC_SHOW_SQL: dict[str, str] = {
    "DATABASES": "SELECT * FROM _fs_global._fs_information_schema._fs_show_databases",
    "FUNCTIONS": "SELECT * FROM _fs_global._fs_information_schema._fs_show_functions",
    "PROCEDURES": "SELECT * FROM _fs_global._fs_information_schema._fs_show_procedures",
    "USERS": _SQL_SHOW_USERS,
    "WAREHOUSES": _SQL_SHOW_WAREHOUSES,
}

_KEY_SHOW_KINDS: dict[str, Literal["PRIMARY", "UNIQUE", "FOREIGN"]] = {
    "PRIMARY KEYS": "PRIMARY",
    "UNIQUE KEYS": "UNIQUE",
    "IMPORTED KEYS": "FOREIGN",
}

# (view_name, default_schema, table_is_schema, allow_table, supports_like_and_terse)
_SCOPED_SHOW: dict[str, tuple[str, bool, bool, bool, bool]] = {
    "SCHEMAS": ("_fs_show_schemas", False, False, False, False),
    "COLUMNS": ("_fs_show_columns", True, False, True, False),
    "STAGES": ("_fs_stages", True, True, False, False),
    "SEQUENCES": ("_fs_show_sequences", True, False, False, False),
    "OBJECTS": ("_fs_show_objects", True, False, False, True),
    "TABLES": ("_fs_show_tables", True, False, False, True),
    "VIEWS": ("_fs_show_views", True, False, False, True),
    "FILE FORMATS": ("_fs_show_file_formats", True, True, False, True),
}


def build_show_query(
    expression: Expr,
    current_database: str | None,
    current_schema: str | None,
    store: TableMetadataStore,
    resolve_table: Callable[[exp.Table], ResolvedTable | None],
    client_params: Sequence[Any] | dict[Any, Any] | None = None,
) -> ShowQuery:
    """Compile any Snowflake SHOW statement into a DuckDB ShowQuery."""
    if isinstance(expression, exp.Command):
        if str(expression.expression).upper().lstrip().startswith("USER FUNCTIONS"):
            return ShowQuery(sql=_STATIC_SHOW_SQL["FUNCTIONS"])
        return _show_parameters(expression, client_params)

    assert isinstance(expression, exp.Show)
    show = expression.name.upper()

    if sql := _STATIC_SHOW_SQL.get(show):
        if show == "DATABASES":
            like, limit_sql, limit_params = _extract_like_and_limit(expression, client_params)
            where_sql, params = _build_where([], like=like)
            return ShowQuery(sql=f"{sql}{where_sql}{limit_sql}", params=(*params, *limit_params))
        return ShowQuery(sql=sql)
    if show == "INDEXES":
        return _show_indexes(expression, current_database, store, resolve_table)
    if key_kind := _KEY_SHOW_KINDS.get(show):
        return _show_keys(expression, current_database, current_schema, kind=key_kind)

    if spec := _SCOPED_SHOW.get(show):
        view_name, default_schema, table_is_schema, allow_table, has_terse_limit = spec
        catalog, schema, table = _parse_show_scope(
            expression,
            current_database,
            current_schema,
            default_schema=default_schema,
            table_is_schema=table_is_schema,
            allow_table=allow_table,
        )
        like, limit_sql, limit_params = (
            _extract_like_and_limit(expression, client_params)
            if has_terse_limit or show == "SCHEMAS"
            else (None, "", [])
        )
        where_sql, params = _build_where(
            [("database_name", catalog), ("schema_name", schema), ("table_name", table)],
            like=like,
        )
        if has_terse_limit and expression.args.get("terse"):
            columns_clause = (
                "created_on, name, 'VIEW' as kind, database_name, schema_name"
                if show == "VIEWS"
                else "created_on, name, kind, database_name, schema_name"
            )
        else:
            columns_clause = "*"
        return ShowQuery(
            sql=f"SELECT {columns_clause} FROM _fs_global._fs_information_schema.{view_name}{where_sql}{limit_sql}",
            params=(*params, *limit_params),
        )

    raise NotImplementedError(expression.sql(dialect="snowflake"))


def describe_table_sql(
    catalog: str | None,
    schema: str | None,
    table: str,
    *,
    source: str = "_fs_information_schema._fs_columns",
    constraint_source: str = "_fs_global._fs_information_schema._fs_constraints",
    constraint_where: str | None = None,
    ext_source: str = "_fs_global._fs_information_schema._fs_columns_ext",
    ext_prefix: str = "ext_",
    ext_where: str | None = None,
) -> str:
    """Build Snowflake-compatible DESCRIBE TABLE/VIEW SQL."""
    c_cat = exp.Literal.string(encode_ident(catalog or "")).sql(dialect="duckdb")
    c_sch = exp.Literal.string(encode_ident(schema or "")).sql(dialect="duckdb")
    c_tbl = exp.Literal.string(encode_ident(table)).sql(dialect="duckdb")
    if constraint_where is None:
        constraint_where = f"database_name = {c_cat} AND schema_name = {c_sch} AND table_name = {c_tbl}"
    if ext_where is None:
        ext_where = f"ext_table_catalog = {c_cat} AND ext_table_schema = {c_sch} AND ext_table_name = {c_tbl}"
    cat_lit = exp.Literal.string(catalog or "").sql(dialect="duckdb")
    sch_lit = exp.Literal.string(schema or "").sql(dialect="duckdb")
    tbl_lit = exp.Literal.string(table).sql(dialect="duckdb")
    return f"""
SELECT
    column_name AS "name",
    CASE WHEN data_type = 'NUMBER' THEN 'NUMBER(' || numeric_precision || ',' || numeric_scale || ')'
         WHEN data_type = 'TEXT' THEN 'VARCHAR(' || coalesce(character_maximum_length,16777216)  || ')'
         WHEN data_type IN ('TIMESTAMP_NTZ', 'TIMESTAMP_LTZ', 'TIMESTAMP_TZ', 'TIME') THEN
             data_type || '(' || coalesce(e.datetime_precision, 9) || ')'
         WHEN data_type = 'BINARY' THEN 'BINARY(' || coalesce(e.length, 8388608) || ')'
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
FROM {source}
LEFT JOIN (
    SELECT
        {sql_decode("col")} AS col,
        bool_or(constraint_type = 'PRIMARY KEY') AS pk,
        bool_or(constraint_type = 'UNIQUE') AS uq
    FROM {constraint_source}, UNNEST(constraint_column_names) AS u(col)
    WHERE {constraint_where}
    GROUP BY col
) c ON c.col = column_name
LEFT JOIN (
    SELECT
        {sql_decode(f"{ext_prefix}column_name")} AS col,
        {ext_prefix}length AS length,
        {ext_prefix}datetime_precision AS datetime_precision
    FROM {ext_source}
    WHERE {ext_where}
) e ON e.col = column_name
WHERE table_catalog = {cat_lit} AND table_schema = {sch_lit} AND table_name = {tbl_lit}
ORDER BY ordinal_position
"""


def describe_info_schema_sql(schema: str, view_name: str) -> str:
    """Build DESCRIBE SQL for an INFORMATION_SCHEMA view."""
    return f"""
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
FROM (DESCRIBE {schema}.{view_name})
"""
