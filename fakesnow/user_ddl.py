"""CREATE / ALTER / DROP / DESCRIBE USER and named key pairs, against the global users tables.

sqlglot has no Snowflake grammar for these statements, so they arrive as an exp.Command holding
the raw text and are parsed here. Only the user properties fakesnow tracks are accepted; anything
else raises rather than being silently dropped, so a test can't pass against a property the
emulator ignored.

See https://docs.snowflake.com/en/sql-reference/sql/create-user
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from string import Template

import snowflake.connector.errors
from duckdb import DuckDBPyConnection
from sqlglot import Expr, exp

from fakesnow import users

USERS_TABLE = users.USERS_TABLE
KEY_PAIRS_TABLE = users.KEY_PAIRS_TABLE

# Properties settable on a user that map directly to a column of the users table. The key-pair
# properties are handled separately because setting one also derives its fingerprint.
_PROPERTY_COLUMNS = {
    "COMMENT": "comment",
    "DAYS_TO_EXPIRY": "days_to_expiry",
    "DEFAULT_NAMESPACE": "default_namespace",
    "DEFAULT_ROLE": "default_role",
    "DEFAULT_SECONDARY_ROLES": "default_secondary_roles",
    "DEFAULT_WAREHOUSE": "default_warehouse",
    "DISABLED": "disabled",
    "DISPLAY_NAME": "display_name",
    "EMAIL": "email",
    "FIRST_NAME": "first_name",
    "LAST_NAME": "last_name",
    "LOGIN_NAME": "login_name",
    "MIDDLE_NAME": "middle_name",
    "MINS_TO_BYPASS_MFA": "mins_to_bypass_mfa",
    "MINS_TO_UNLOCK": "mins_to_unlock",
    "MUST_CHANGE_PASSWORD": "must_change_password",
    "PASSWORD": "password",
    "TYPE": "type",
}

# Registered public keys. Each carries a derived fingerprint and a set time, which snowflake
# reports as separate read-only properties.
_KEY_PROPERTIES = {"RSA_PUBLIC_KEY": "rsa_public_key", "RSA_PUBLIC_KEY_2": "rsa_public_key_2"}

# Login names are case-insensitive and stored upper case, so a JWT issuer matches whatever
# casing the client used.
_UPPER_CASE_PROPERTIES = {"LOGIN_NAME"}

_IDENTIFIER = r'"(?:[^"]|"")*"|[A-Za-z_][\w$]*'

# The clauses are captured rather than searched for again later, because a property value or a
# quoted user name can contain the words OR REPLACE or IF NOT EXISTS.
_CREATE_USER = re.compile(
    rf"""(?P<or_replace>OR\s+REPLACE\s+)?USER\s+(?P<if_not_exists>IF\s+NOT\s+EXISTS\s+)?
        (?P<name>{_IDENTIFIER})(?P<properties>.*)""",
    re.IGNORECASE | re.DOTALL | re.VERBOSE,
)

_ALTER_USER = re.compile(
    rf"""USER\s+(?:IF\s+EXISTS\s+)?(?P<name>{_IDENTIFIER})\s+
        (?P<action>SET|UNSET)\s+(?P<properties>.*)""",
    re.IGNORECASE | re.DOTALL | re.VERBOSE,
)

# https://docs.snowflake.com/en/sql-reference/sql/alter-user-add-key-pair and its REMOVE
# counterpart. Snowflake lets the user name be omitted, to name the current user; fakesnow has no
# session user to fall back on, so the name is required here.
_ADD_KEY_PAIR = re.compile(
    rf"""USER\s+(?:IF\s+EXISTS\s+)?(?P<name>{_IDENTIFIER})\s+
        ADD\s+KEY\s+PAIR\s+(?P<key_name>{_IDENTIFIER})\s+(?P<properties>.*)""",
    re.IGNORECASE | re.DOTALL | re.VERBOSE,
)

_REMOVE_KEY_PAIR = re.compile(
    rf"""USER\s+(?:IF\s+EXISTS\s+)?(?P<name>{_IDENTIFIER})\s+
        REMOVE\s+KEY\s+PAIR\s+(?P<key_name>{_IDENTIFIER})""",
    re.IGNORECASE | re.DOTALL | re.VERBOSE,
)

# Anchored on the whole statement rather than searching for the action, so that a property value
# mentioning a key pair isn't mistaken for one of these commands.
_KEY_PAIR_ACTION = re.compile(
    rf"""USER\s+(?:IF\s+EXISTS\s+)?(?:{_IDENTIFIER})\s+
        (?P<action>ADD|REMOVE|MODIFY|ROTATE)\s+KEY\s+PAIR\b""",
    re.IGNORECASE | re.VERBOSE,
)

# The same, with the user name left out for the current user, which fakesnow doesn't have.
_KEY_PAIR_WITHOUT_USER = re.compile(r"USER\s+(?:ADD|REMOVE|MODIFY|ROTATE)\s+KEY\s+PAIR\b", re.IGNORECASE)

_SHOW_USER_KEY_PAIRS = re.compile(
    rf"""USER\s+KEY\s+PAIRS(?:\s+FOR\s+USER\s+(?P<name>{_IDENTIFIER}))?""",
    re.IGNORECASE | re.DOTALL | re.VERBOSE,
)

# Settable when adding a key pair. PUBLIC_KEY is required, the rest optional.
_KEY_PAIR_PROPERTIES = {"PUBLIC_KEY", "ROLE_RESTRICTION", "DAYS_TO_EXPIRY", "COMMENT"}

# Names snowflake keeps for the legacy RSA_PUBLIC_KEY and RSA_PUBLIC_KEY_2 properties, which the
# key pair commands refuse to touch.
_RESERVED_KEY_PAIR_NAMES = {"PUBLIC_KEY_1", "PUBLIC_KEY_2"}

_DROP_USER = re.compile(
    rf"""USER\s+(?:IF\s+EXISTS\s+)?(?P<name>{_IDENTIFIER})\s*;?\s*$""",
    re.IGNORECASE | re.DOTALL,
)

_GRANT_ROLE_TO_USER = re.compile(r"ROLE\s+.+?\s+TO\s+USER\s+.+", re.IGNORECASE | re.DOTALL)

# NAME = VALUE, where VALUE is a quoted string, a parenthesised list, or a bare token.
_PROPERTY = re.compile(
    r"""(?P<name>[A-Za-z_][\w$]*)\s*=\s*(?P<value>'(?:[^']|'')*'|\([^)]*\)|[^\s,]+)""",
    re.IGNORECASE,
)


def _does_not_exist(name: str) -> snowflake.connector.errors.ProgrammingError:
    return snowflake.connector.errors.ProgrammingError(
        msg=f"SQL compilation error:\nUser '{name}' does not exist or not authorized.",
        errno=2003,
        sqlstate="02000",
    )


def _key_pair_does_not_exist(name: str) -> snowflake.connector.errors.ProgrammingError:
    return snowflake.connector.errors.ProgrammingError(
        msg=f"SQL compilation error:\nKey pair '{name}' does not exist or not authorized.",
        errno=2003,
        sqlstate="02000",
    )


def _invalid_key_pair(reason: str) -> snowflake.connector.errors.ProgrammingError:
    # The key pair commands are documented without their error messages, so these are modelled on
    # snowflake's other SQL compilation errors rather than taken from it.
    return snowflake.connector.errors.ProgrammingError(
        msg=f"SQL compilation error:\n{reason}", errno=1003, sqlstate="42000"
    )


def _unparsed(statement: str) -> NotImplementedError:
    return NotImplementedError(f"`{statement.strip()}`")


def _unquote_identifier(name: str) -> str:
    """Resolve a user name the way snowflake does: quoted as written, unquoted upper cased."""
    if name.startswith('"') and name.endswith('"'):
        return name[1:-1].replace('""', '"')
    return name.upper()


def _literal(value: str | None) -> str:
    return "NULL" if value is None else exp.Literal.string(value).sql(dialect="duckdb")


def _parse_properties(text: str, statement: str) -> dict[str, str]:
    """Parse a `NAME = VALUE ...` property list, keyed by upper case property name."""
    properties = {}
    position = 0
    for match in _PROPERTY.finditer(text):
        # Anything between properties other than separators means we misread the statement.
        if text[position : match.start()].strip(" \t\r\n,"):
            raise _unparsed(statement)
        position = match.end()

        name = match["name"].upper()
        value = match["value"]
        if value.startswith("'"):
            value = value[1:-1].replace("''", "'")
        elif value.upper() in ("TRUE", "FALSE"):
            # snowflake reports boolean properties in lower case whatever the statement used
            value = value.lower()
        else:
            # an unquoted value is an identifier, so snowflake upper cases it
            value = value.upper()
        properties[name] = value.upper() if name in _UPPER_CASE_PROPERTIES else value

    if text[position:].strip(" \t\r\n,;"):
        raise _unparsed(statement)

    return properties


def _assignments(properties: dict[str, str]) -> dict[str, str]:
    """Map parsed properties to `column: sql literal` assignments on the users table."""
    assignments: dict[str, str] = {}
    for name, value in properties.items():
        if column := _PROPERTY_COLUMNS.get(name):
            assignments[column] = _literal(value)
            if column == "password":
                assignments["password_last_set_time"] = "now()"
        elif column := _KEY_PROPERTIES.get(name):
            public_key = users.normalised_public_key(value)
            assignments[column] = _literal(public_key)
            assignments[f"{column}_fp"] = _literal(users.fingerprint(public_key))
            assignments[f"{column}_last_set_time"] = "now()"
        else:
            raise NotImplementedError(f"USER property {name}")

    return assignments


def _unset_assignments(text: str) -> dict[str, str]:
    assignments: dict[str, str] = {}
    for name in (n.strip().upper() for n in text.strip().rstrip(";").split(",")):
        if column := _PROPERTY_COLUMNS.get(name):
            assignments[column] = "NULL"
        elif column := _KEY_PROPERTIES.get(name):
            assignments[column] = "NULL"
            assignments[f"{column}_fp"] = "NULL"
            assignments[f"{column}_last_set_time"] = "NULL"
        else:
            raise NotImplementedError(f"UNSET of USER property {name}")

    return assignments


def _delete_key_pairs(duck_conn: DuckDBPyConnection, name: str) -> None:
    """Discard a user's key pairs, because they belong to the user being dropped or replaced.

    A statement transforms to a single duckdb statement, so this runs here rather than being
    rewritten into the delete or insert the caller returns.
    """
    duck_conn.execute(f"delete from {KEY_PAIRS_TABLE} where user_name = {_literal(name)}")


def _exists(duck_conn: DuckDBPyConnection, name: str) -> bool:
    rows = duck_conn.sql(f"select 1 from {USERS_TABLE} where name = {_literal(name)}").fetchall()
    return bool(rows)


@dataclass(frozen=True)
class UserDdlResult:
    """What running a user statement does, for the engine to carry out.

    `sql` is run first, if there is any. `status` is the single status row snowflake reports for
    DDL; when it is None the rows of `sql` are the result instead, as for SHOW and DESCRIBE.
    """

    sql: str | None = None
    status: str | None = None
    is_ddl: bool = True


def _success_nop() -> UserDdlResult:
    """A statement that does nothing, but is still DDL and so must commit the open transaction."""
    return UserDdlResult(status="Statement executed successfully.")


def _with_status(sql: str, status: str) -> UserDdlResult:
    return UserDdlResult(sql=sql, status=status)


def _rows(sql: str) -> UserDdlResult:
    """SHOW and DESCRIBE report rows, and are not DDL, so they don't commit."""
    return UserDdlResult(sql=sql, is_ddl=False)


def _already_exists(name: str) -> snowflake.connector.errors.ProgrammingError:
    return snowflake.connector.errors.ProgrammingError(
        msg=f"SQL compilation error:\nObject '{name}' already exists.", errno=2002, sqlstate="42710"
    )


def create_user(expression: Expr, duck_conn: DuckDBPyConnection) -> UserDdlResult | None:
    """Transform CREATE USER into an insert into the global users table.

    https://docs.snowflake.com/en/sql-reference/sql/create-user
    """
    if not isinstance(expression, exp.Command) or expression.this.upper() != "CREATE":
        return None

    statement = expression.expression.strip()
    if not re.match(r"(?:OR\s+REPLACE\s+)?USER\b", statement, re.IGNORECASE):
        return None

    match = _CREATE_USER.fullmatch(statement.rstrip(";").strip())
    if not match:
        raise _unparsed(statement)

    name = _unquote_identifier(match["name"])
    or_replace = bool(match["or_replace"])
    if _exists(duck_conn, name) and not or_replace:
        if match["if_not_exists"]:
            return UserDdlResult(status=f"User {name} already exists, statement succeeded.")
        raise _already_exists(name)

    assignments = _assignments(_parse_properties(match["properties"], statement))

    if or_replace:
        _delete_key_pairs(duck_conn, name)

    assignments.setdefault("login_name", _literal(name.upper()))
    assignments.setdefault("display_name", _literal(name))
    assignments["name"] = _literal(name)
    assignments["created_on"] = "now()"

    if or_replace:
        for column in duck_conn.sql(f"DESCRIBE {USERS_TABLE}").fetchall():
            assignments.setdefault(column[0], "NULL")

    columns = ", ".join(assignments)
    values = ", ".join(assignments.values())
    insert = f"INSERT {'OR REPLACE ' if or_replace else ''}INTO {USERS_TABLE} ({columns}) VALUES ({values})"
    return _with_status(insert, f"User {name} successfully created.")


def alter_user(expression: Expr, duck_conn: DuckDBPyConnection) -> UserDdlResult | None:
    """Transform ALTER USER ... SET/UNSET into an update of the global users table.

    This is how a public key is registered for key-pair authentication, see
    https://docs.snowflake.com/en/sql-reference/sql/alter-user
    """
    if not isinstance(expression, exp.Command) or expression.this.upper() != "ALTER":
        return None

    statement = expression.expression.strip()
    if not re.match(r"USER\b", statement, re.IGNORECASE):
        return None

    body = statement.rstrip(";").strip()

    if action := _KEY_PAIR_ACTION.match(body):
        return _alter_key_pair(action["action"].upper(), body, statement, duck_conn)
    if _KEY_PAIR_WITHOUT_USER.match(body):
        raise NotImplementedError("ALTER USER ... KEY PAIR without a user name")

    match = _ALTER_USER.fullmatch(body)
    if not match:
        raise _unparsed(statement)

    name = _unquote_identifier(match["name"])
    if match["action"].upper() == "SET":
        assignments = _assignments(_parse_properties(match["properties"], statement))
    else:
        assignments = _unset_assignments(match["properties"])

    if not _exists(duck_conn, name):
        if re.match(r"\bUSER\s+IF\s+EXISTS\b", statement, re.IGNORECASE):
            return _success_nop()
        raise _does_not_exist(name)

    updates = ", ".join(f"{column} = {value}" for column, value in assignments.items())
    update = f"UPDATE {USERS_TABLE} SET {updates} WHERE name = {_literal(name)}"
    return _with_status(update, "Statement executed successfully.")


def drop_user(expression: Expr, duck_conn: DuckDBPyConnection) -> UserDdlResult | None:
    """Transform DROP USER into a delete from the global users table.

    https://docs.snowflake.com/en/sql-reference/sql/drop-user
    """
    if not isinstance(expression, exp.Command) or expression.this.upper() != "DROP":
        return None

    statement = expression.expression.strip()
    if not re.match(r"USER\b", statement, re.IGNORECASE):
        return None

    match = _DROP_USER.fullmatch(statement)
    if not match:
        raise _unparsed(statement)

    name = _unquote_identifier(match["name"])
    if not _exists(duck_conn, name):
        if re.match(r"USER\s+IF\s+EXISTS\b", statement, re.IGNORECASE):
            return _success_nop()
        raise _does_not_exist(name)

    _delete_key_pairs(duck_conn, name)
    delete = f"DELETE FROM {USERS_TABLE} WHERE name = {_literal(name)}"
    return _with_status(delete, f"User {name} successfully dropped.")


def _alter_key_pair(action: str, body: str, statement: str, duck_conn: DuckDBPyConnection) -> UserDdlResult:
    """Dispatch the ALTER USER ... KEY PAIR sub-commands.

    https://docs.snowflake.com/en/sql-reference/sql/alter-user-add-key-pair
    """
    if action == "ADD" and (match := _ADD_KEY_PAIR.fullmatch(body)):
        return _add_key_pair(match, statement, duck_conn)

    if action == "REMOVE" and (match := _REMOVE_KEY_PAIR.fullmatch(body)):
        return _remove_key_pair(match, duck_conn)

    if action in ("MODIFY", "ROTATE"):
        raise NotImplementedError(f"ALTER USER ... {action} KEY PAIR")

    raise _unparsed(statement)


def _key_pair_user(match: re.Match[str], duck_conn: DuckDBPyConnection) -> str | None:
    """Resolve the user a key pair command names, or None when IF EXISTS excuses a missing one."""
    name = _unquote_identifier(match["name"])
    if _exists(duck_conn, name):
        return name
    if re.match(r"USER\s+IF\s+EXISTS\b", match.group(0), re.IGNORECASE):
        return None
    raise _does_not_exist(name)


def _key_pair_name(match: re.Match[str]) -> str:
    key_name = _unquote_identifier(match["key_name"])
    if key_name in _RESERVED_KEY_PAIR_NAMES:
        raise _invalid_key_pair(f"'{key_name}' is a reserved key pair name for the RSA_PUBLIC_KEY user properties.")
    return key_name


def _expires_at(days_to_expiry: str | None) -> str:
    if days_to_expiry is None:
        return "NULL"

    try:
        days = int(days_to_expiry)
    except ValueError:
        days = 0
    if days < 1:
        raise _invalid_key_pair(f"invalid value [{days_to_expiry}] for parameter 'DAYS_TO_EXPIRY'")

    return f"now() + interval {days} day"


def _add_key_pair(match: re.Match[str], statement: str, duck_conn: DuckDBPyConnection) -> UserDdlResult:
    """Transform ALTER USER ... ADD KEY PAIR into an insert into the global key pairs table."""
    key_name = _key_pair_name(match)
    properties = _parse_properties(match["properties"], statement)
    if unknown := sorted(set(properties) - _KEY_PAIR_PROPERTIES):
        raise NotImplementedError(f"ADD KEY PAIR property {unknown[0]}")
    if "PUBLIC_KEY" not in properties:
        raise _invalid_key_pair("ADD KEY PAIR requires PUBLIC_KEY.")

    # Validate the key and the expiry before looking the user up, so a bad statement is reported
    # the same way whether or not the user happens to exist.
    public_key = users.normalised_public_key(properties["PUBLIC_KEY"])
    expires_at = _expires_at(properties.get("DAYS_TO_EXPIRY"))

    name = _key_pair_user(match, duck_conn)
    if name is None:
        return _success_nop()

    rows = duck_conn.sql(
        f"select 1 from {KEY_PAIRS_TABLE} where user_name = {_literal(name)} and name = {_literal(key_name)}"
    ).fetchall()
    if rows:
        raise _already_exists(key_name)

    values = {
        "name": _literal(key_name),
        "user_name": _literal(name),
        "public_key": _literal(public_key),
        "fingerprint": _literal(users.fingerprint(public_key)),
        "role_scope": _literal(properties.get("ROLE_RESTRICTION")),
        "comment": _literal(properties.get("COMMENT")),
        "created_on": "now()",
        # snowflake records the user that registered the key pair; fakesnow has no session user.
        "created_by": "NULL",
        "expires_at": expires_at,
    }
    insert = f"INSERT INTO {KEY_PAIRS_TABLE} ({', '.join(values)}) VALUES ({', '.join(values.values())})"
    return _with_status(insert, "Statement executed successfully.")


def _remove_key_pair(match: re.Match[str], duck_conn: DuckDBPyConnection) -> UserDdlResult:
    """Transform ALTER USER ... REMOVE KEY PAIR into a delete from the global key pairs table."""
    key_name = _key_pair_name(match)

    name = _key_pair_user(match, duck_conn)
    if name is None:
        return _success_nop()

    where = f"user_name = {_literal(name)} and name = {_literal(key_name)}"
    if not duck_conn.sql(f"select 1 from {KEY_PAIRS_TABLE} where {where}").fetchall():
        raise _key_pair_does_not_exist(key_name)

    delete = f"DELETE FROM {KEY_PAIRS_TABLE} WHERE {where}"
    return _with_status(delete, "Statement executed successfully.")


# https://docs.snowflake.com/en/sql-reference/sql/show-user-key-pairs. The public key itself is
# never reported back, only its fingerprint. rotated_to stays null because fakesnow doesn't
# implement ROTATE KEY PAIR, which is the only thing that sets it.
SQL_SHOW_USER_KEY_PAIRS = Template(
    """
SELECT
    name, user_name, fingerprint, role_scope,
    CASE WHEN expires_at IS NOT NULL AND expires_at <= now() THEN 'EXPIRED' ELSE 'ACTIVE' END AS status,
    comment, created_on, created_by, last_used_on, expires_at, rotated_to
FROM ${table}
WHERE user_name = ${name}
ORDER BY name
"""
)


def show_user_key_pairs(expression: Expr, duck_conn: DuckDBPyConnection) -> UserDdlResult | None:
    """Transform SHOW USER KEY PAIRS into a query against the global key pairs table.

    https://docs.snowflake.com/en/sql-reference/sql/show-user-key-pairs
    """
    if not isinstance(expression, exp.Command) or expression.this.upper() != "SHOW":
        return None

    statement = expression.expression.strip()
    if not re.match(r"USER\s+KEY\s+PAIRS\b", statement, re.IGNORECASE):
        return None

    match = _SHOW_USER_KEY_PAIRS.fullmatch(statement.rstrip(";").strip())
    if not match:
        raise _unparsed(statement)
    if not match["name"]:
        # Snowflake defaults to the current user, which fakesnow doesn't have.
        raise NotImplementedError("SHOW USER KEY PAIRS without FOR USER")

    name = _unquote_identifier(match["name"])
    if not _exists(duck_conn, name):
        raise _does_not_exist(name)

    return _rows(SQL_SHOW_USER_KEY_PAIRS.substitute(table=KEY_PAIRS_TABLE, name=_literal(name)))


def grant_role_to_user(expression: Expr) -> UserDdlResult | None:
    """Accept GRANT ROLE ... TO USER as a no-op.

    fakesnow has no privilege model, so granting a role can neither succeed nor fail
    meaningfully; reporting success lets setup scripts that grant roles run.
    """
    if (
        isinstance(expression, exp.Command)
        and expression.this.upper() == "GRANT"
        and _GRANT_ROLE_TO_USER.fullmatch(expression.expression.strip().rstrip(";"))
    ):
        return _success_nop()

    return None


# Properties of https://docs.snowflake.com/en/sql-reference/sql/desc-user, in the order snowflake
# reports them. Each is (property, value expression, default). A value of NULL marks a property
# fakesnow doesn't track; it reads as unset rather than as a wrong value.
_DESCRIBE_PROPERTIES = [
    ("NAME", "name", "null"),
    ("COMMENT", "comment", "null"),
    ("DISPLAY_NAME", "display_name", "null"),
    ("TYPE", "coalesce(type, 'PERSON')", "null"),
    ("LOGIN_NAME", "login_name", "null"),
    ("FIRST_NAME", "first_name", "null"),
    ("MIDDLE_NAME", "middle_name", "null"),
    ("LAST_NAME", "last_name", "null"),
    ("EMAIL", "email", "null"),
    ("PASSWORD", "case when password is null then null else '********' end", "null"),
    ("MUST_CHANGE_PASSWORD", "coalesce(must_change_password, 'false')", "false"),
    ("DISABLED", "coalesce(disabled, 'false')", "false"),
    ("SNOWFLAKE_LOCK", "coalesce(snowflake_lock, 'false')", "false"),
    ("SNOWFLAKE_SUPPORT", "'false'", "false"),
    ("DAYS_TO_EXPIRY", "days_to_expiry", "null"),
    ("MINS_TO_UNLOCK", "mins_to_unlock", "null"),
    ("DEFAULT_WAREHOUSE", "default_warehouse", "null"),
    ("DEFAULT_NAMESPACE", "default_namespace", "null"),
    ("DEFAULT_ROLE", "default_role", "null"),
    ("DEFAULT_SECONDARY_ROLES", "coalesce(default_secondary_roles, '[]')", "[ALL]"),
    ("EXT_AUTHN_DUO", "coalesce(ext_authn_duo, 'false')", "false"),
    ("EXT_AUTHN_UID", "ext_authn_uid", "null"),
    ("DEFAULT_MFA_METHOD", "null", "null"),
    ("HAS_MFA", "'false'", "false"),
    ("HAS_PAT", "'false'", "false"),
    ("MINS_TO_BYPASS_MFA", "mins_to_bypass_mfa", "null"),
    ("MINS_TO_BYPASS_NETWORK_POLICY", "null", "null"),
    ("RSA_PUBLIC_KEY", "rsa_public_key", "null"),
    ("RSA_PUBLIC_KEY_FP", "rsa_public_key_fp", "null"),
    ("RSA_PUBLIC_KEY_LAST_SET_TIME", "rsa_public_key_last_set_time::varchar", "null"),
    ("RSA_PUBLIC_KEY_2", "rsa_public_key_2", "null"),
    ("RSA_PUBLIC_KEY_2_FP", "rsa_public_key_2_fp", "null"),
    ("RSA_PUBLIC_KEY_2_LAST_SET_TIME", "rsa_public_key_2_last_set_time::varchar", "null"),
    ("PASSWORD_LAST_SET_TIME", "password_last_set_time::varchar", "null"),
    ("CUSTOM_LANDING_PAGE_URL", "null", "null"),
    ("CUSTOM_LANDING_PAGE_URL_FLUSH_NEXT_UI_LOAD", "'false'", "false"),
    ("ALLOWED_INTERFACES", "'[ALL]'", "null"),
]

SQL_DESCRIBE_USER = Template(
    """
SELECT
    p.property AS "property",
    p.value AS "value",
    p."default" AS "default",
    p.description AS "description"
FROM ${table} AS u, unnest([${properties}]) AS t(p)
WHERE u.name = ${name}
ORDER BY p.ord
"""
)


def _property_struct(ordinal: int, prop: str, value: str, default: str) -> str:
    default_sql = "NULL::varchar" if default == "null" else _literal(default)
    return (
        f"{{'ord': {ordinal}, 'property': " + _literal(prop) + ", 'value': (" + value + ")::varchar"
        ", 'default': " + default_sql + ", 'description': NULL::varchar}"
    )


def _describe_user_sql(name: str) -> str:
    # unnest doesn't preserve the list's order, so each property carries its position and the
    # query sorts by it, to report them in snowflake's order.
    properties = ", ".join(_property_struct(i, *p) for i, p in enumerate(_DESCRIBE_PROPERTIES))
    return SQL_DESCRIBE_USER.substitute(table=USERS_TABLE, properties=properties, name=_literal(name))


def describe_user(expression: Expr, duck_conn: DuckDBPyConnection) -> UserDdlResult | None:
    """Transform DESCRIBE USER into a property/value listing of the global users table.

    This is how the fingerprint of a registered public key is read back, see
    https://docs.snowflake.com/en/sql-reference/sql/desc-user
    """
    if (
        not isinstance(expression, exp.Describe)
        or str(expression.args.get("style") or "").upper() != "USER"
        or not (table := expression.find(exp.Table))
    ):
        return None

    # Snowflake's casing rules are applied here rather than relying on a lowering pass, so the
    # name resolves the same way as in every other user statement.
    identifier = table.this
    name = table.name if isinstance(identifier, exp.Identifier) and identifier.quoted else table.name.upper()
    if not _exists(duck_conn, name):
        raise _does_not_exist(name)

    return _rows(_describe_user_sql(name))


# Order matters only in that each entry point recognises its own statement and returns None for
# anything else, so the first non-None answer is the one that owns the statement.
_HANDLERS = (create_user, alter_user, drop_user, show_user_key_pairs, describe_user)


def plan(expression: Expr, duck_conn: DuckDBPyConnection) -> UserDdlResult | None:
    """Return how to run `expression` if it is a user statement, otherwise None."""
    if (granted := grant_role_to_user(expression)) is not None:
        return granted
    for handler in _HANDLERS:
        if (result := handler(expression, duck_conn)) is not None:
            return result
    return None


def is_user_statement(expression: Expr) -> bool:
    """Whether `expression` is a user statement, decided without touching the database.

    The planner runs before the engine has a connection, so this only inspects the statement.
    """
    if isinstance(expression, exp.Describe):
        return str(expression.args.get("style") or "").upper() == "USER"
    if not isinstance(expression, exp.Command) or not isinstance(expression.expression, str):
        return False

    command = expression.this.upper()
    body = expression.expression.strip()
    if command == "GRANT":
        return bool(_GRANT_ROLE_TO_USER.fullmatch(body.rstrip(";")))
    if command == "CREATE":
        return bool(re.match(r"(?:OR\s+REPLACE\s+)?USER\b", body, re.IGNORECASE))
    if command in ("ALTER", "DROP"):
        return bool(re.match(r"USER\b", body, re.IGNORECASE))
    if command == "SHOW":
        return bool(re.match(r"USER\s+KEY\s+PAIRS\b", body, re.IGNORECASE))
    return False


def is_ddl_statement(expression: Expr) -> bool:
    """Whether a user statement is DDL, and so commits an open transaction before it runs.

    SHOW and DESCRIBE only read. Decided without the database, so the engine can commit before
    resolving the statement, which itself writes to the global tables.
    """
    if isinstance(expression, exp.Describe):
        return False
    return not (isinstance(expression, exp.Command) and expression.this.upper() == "SHOW")
