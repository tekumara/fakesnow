import pytest
import snowflake.connector
import snowflake.connector.cursor
from snowflake.connector.errors import ProgrammingError

from tests import keys


def desc_user(cur: snowflake.connector.cursor.SnowflakeCursor, name: str) -> dict[str, str | None]:
    cur.execute(f"DESC USER {name}")
    return {row[0]: row[1] for row in cur.fetchall()}


def test_show_users_base_case(cur: snowflake.connector.cursor.SnowflakeCursor):
    result = cur.execute("SHOW USERS")
    assert result
    assert result.fetchall() == []


def test_show_users_with_users(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")
    cur.execute("CREATE USER bar")

    result = cur.execute("SHOW USERS")
    assert result

    rows = result.fetchall()
    names = [row[0] for row in rows]
    assert names == ["FOO", "BAR"]


def test_create_user_status(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")
    assert cur.fetchall() == [("User FOO successfully created.",)]


def test_create_user_quoted_name_keeps_case(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('CREATE USER "foo"')

    cur.execute("SHOW USERS")
    assert [row[0] for row in cur.fetchall()] == ["foo"]


def test_create_user_properties(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute(
        """
        CREATE USER foo
        PASSWORD = 'Aa$0secret'
        LOGIN_NAME = 'foo_login'
        FIRST_NAME = 'Hello'
        LAST_NAME = 'World'
        DEFAULT_ROLE = 'ACCOUNTADMIN'
        EMAIL = 'foo@example.com'
        MUST_CHANGE_PASSWORD = false
        DEFAULT_WAREHOUSE = COMPUTE_WH
        """
    )

    properties = desc_user(cur, "foo")
    assert properties["NAME"] == "FOO"
    # login names are case-insensitive and stored upper case
    assert properties["LOGIN_NAME"] == "FOO_LOGIN"
    assert properties["FIRST_NAME"] == "Hello"
    assert properties["LAST_NAME"] == "World"
    assert properties["EMAIL"] == "foo@example.com"
    assert properties["DEFAULT_ROLE"] == "ACCOUNTADMIN"
    assert properties["DEFAULT_WAREHOUSE"] == "COMPUTE_WH"
    assert properties["MUST_CHANGE_PASSWORD"] == "false"
    # the password itself is never reported
    assert properties["PASSWORD"] == "********"


def test_create_user_login_name_defaults_to_name(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")

    assert desc_user(cur, "foo")["LOGIN_NAME"] == "FOO"


def test_create_user_already_exists(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")

    with pytest.raises(ProgrammingError, match="Object 'FOO' already exists"):
        cur.execute("CREATE USER foo")


def test_create_user_if_not_exists(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo EMAIL = 'first@example.com'")
    cur.execute("CREATE USER IF NOT EXISTS foo EMAIL = 'second@example.com'")

    assert cur.fetchall() == [("User FOO already exists, statement succeeded.",)]
    assert desc_user(cur, "foo")["EMAIL"] == "first@example.com"


def test_create_or_replace_user(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo EMAIL = 'first@example.com'")
    cur.execute("CREATE OR REPLACE USER foo EMAIL = 'second@example.com'")

    cur.execute("SHOW USERS")
    assert len(cur.fetchall()) == 1
    assert desc_user(cur, "foo")["EMAIL"] == "second@example.com"


def test_create_user_unsupported_property(cur: snowflake.connector.cursor.SnowflakeCursor):
    with pytest.raises(ProgrammingError, match="NETWORK_POLICY"):
        cur.execute("CREATE USER foo NETWORK_POLICY = 'allow_all'")


def test_create_user_with_rsa_public_key(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute(f"CREATE USER foo RSA_PUBLIC_KEY = '{keys.public_key()}'")

    properties = desc_user(cur, "foo")
    assert properties["RSA_PUBLIC_KEY"] == keys.public_key()
    assert properties["RSA_PUBLIC_KEY_FP"] == keys.FINGERPRINT


def test_alter_user_set_rsa_public_key(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")
    cur.execute(f"ALTER USER foo SET RSA_PUBLIC_KEY='{keys.public_key()}'")

    properties = desc_user(cur, "foo")
    assert properties["RSA_PUBLIC_KEY"] == keys.public_key()
    assert properties["RSA_PUBLIC_KEY_FP"] == keys.FINGERPRINT
    assert properties["RSA_PUBLIC_KEY_LAST_SET_TIME"] is not None


def test_alter_user_set_rsa_public_key_2(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute(f"CREATE USER foo RSA_PUBLIC_KEY = '{keys.public_key()}'")
    cur.execute(f"alter user foo set rsa_public_key_2='{keys.public_key('rsa_key_2')}'")

    properties = desc_user(cur, "foo")
    # setting the second key leaves the first in place, so both authenticate during a rotation
    assert properties["RSA_PUBLIC_KEY_FP"] == keys.FINGERPRINT
    assert properties["RSA_PUBLIC_KEY_2_FP"] == keys.FINGERPRINT_2


def test_alter_user_unset_rsa_public_key(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute(f"CREATE USER foo RSA_PUBLIC_KEY = '{keys.public_key()}'")
    cur.execute("ALTER USER foo UNSET RSA_PUBLIC_KEY")

    properties = desc_user(cur, "foo")
    assert properties["RSA_PUBLIC_KEY"] is None
    assert properties["RSA_PUBLIC_KEY_FP"] is None


def test_replace_user_unsets_rsa_key(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute(f"CREATE USER foo EMAIL = 'foo@example.com' RSA_PUBLIC_KEY = '{keys.public_key()}'")
    properties = desc_user(cur, "foo")
    assert properties["RSA_PUBLIC_KEY"] is not None
    assert properties["EMAIL"] == "foo@example.com"

    cur.execute("CREATE OR REPLACE USER foo EMAIL = 'foo1@example.com'")

    properties = desc_user(cur, "foo")
    assert properties["RSA_PUBLIC_KEY"] is None
    assert properties["EMAIL"] == "foo1@example.com"


def test_alter_user_set_rsa_public_key_accepts_pem(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")
    cur.execute(f"ALTER USER foo SET RSA_PUBLIC_KEY='{keys.public_key_pem()}'")

    # the delimiters and line breaks are stripped, leaving the value snowflake stores
    assert desc_user(cur, "foo")["RSA_PUBLIC_KEY"] == keys.public_key()


def test_alter_user_rejects_malformed_rsa_public_key(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")

    with pytest.raises(ProgrammingError, match="invalid RSA public key"):
        cur.execute("ALTER USER foo SET RSA_PUBLIC_KEY='not a key'")


def test_alter_user_rejects_private_key_as_public_key(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")
    private_key_body = (keys.KEYS_DIR / "rsa_key.p8").read_text()

    with pytest.raises(ProgrammingError, match="invalid RSA public key"):
        cur.execute(f"ALTER USER foo SET RSA_PUBLIC_KEY='{private_key_body}'")


def test_alter_user_unknown_user(cur: snowflake.connector.cursor.SnowflakeCursor):
    with pytest.raises(ProgrammingError, match="User 'FOO' does not exist or not authorized"):
        cur.execute("ALTER USER foo SET EMAIL = 'foo@example.com'")


def test_alter_user_if_exists_unknown_user(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("ALTER USER IF EXISTS foo SET EMAIL = 'foo@example.com'")

    assert cur.fetchall() == [("Statement executed successfully.",)]


def test_drop_user(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")
    cur.execute("DROP USER foo")

    assert cur.fetchall() == [("User FOO successfully dropped.",)]
    cur.execute("SHOW USERS")
    assert cur.fetchall() == []


def test_drop_user_unknown_user(cur: snowflake.connector.cursor.SnowflakeCursor):
    with pytest.raises(ProgrammingError, match="User 'FOO' does not exist or not authorized"):
        cur.execute("DROP USER foo")


def test_desc_user_unknown_user(cur: snowflake.connector.cursor.SnowflakeCursor):
    with pytest.raises(ProgrammingError, match="User 'FOO' does not exist or not authorized"):
        cur.execute("DESC USER foo")


def test_show_users_has_rsa_public_key(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER without_key")
    cur.execute(f"CREATE USER with_key RSA_PUBLIC_KEY = '{keys.public_key()}'")

    cur.execute("SHOW USERS")
    has_key = {row[0]: row[25] for row in cur.fetchall()}
    assert has_key == {"WITHOUT_KEY": "false", "WITH_KEY": "true"}


def test_grant_role_to_user(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")
    cur.execute("""GRANT ROLE IDENTIFIER('"ACCOUNTADMIN"') TO USER IDENTIFIER('foo')""")

    assert cur.fetchall() == [("Statement executed successfully.",)]


def test_create_user_trailing_semicolon(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute(
        f"""CREATE OR REPLACE USER foo
        EMAIL = 'foo@example.com'
        RSA_PUBLIC_KEY = '{keys.public_key()}'
        DEFAULT_WAREHOUSE = COMPUTE_WH;
        """
    )

    properties = desc_user(cur, "foo")
    assert properties["DEFAULT_WAREHOUSE"] == "COMPUTE_WH"
    assert properties["RSA_PUBLIC_KEY_FP"] == keys.FINGERPRINT


def test_alter_user_set_several_properties(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")
    cur.execute(f"ALTER USER foo SET EMAIL = 'foo@example.com' RSA_PUBLIC_KEY = '{keys.public_key()}'")

    properties = desc_user(cur, "foo")
    assert properties["EMAIL"] == "foo@example.com"
    assert properties["RSA_PUBLIC_KEY_FP"] == keys.FINGERPRINT


def test_alter_user_unset_several_properties(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute(f"CREATE USER foo COMMENT = 'hi' RSA_PUBLIC_KEY = '{keys.public_key()}'")
    cur.execute("ALTER USER foo UNSET RSA_PUBLIC_KEY, COMMENT")

    properties = desc_user(cur, "foo")
    assert properties["RSA_PUBLIC_KEY"] is None
    assert properties["COMMENT"] is None


def test_user_commands_without_current_database(_fakesnow_no_auto_create: None):
    # users are account-level objects, so they don't need a current database
    with snowflake.connector.connect() as conn, conn.cursor() as cur:
        cur.execute("CREATE USER foo EMAIL = 'foo@example.com'")
        assert cur.fetchall() == [("User FOO successfully created.",)]

        assert desc_user(cur, "foo")["EMAIL"] == "foo@example.com"

        cur.execute("DROP USER foo")
        assert cur.fetchall() == [("User FOO successfully dropped.",)]


# Named key pairs, see https://docs.snowflake.com/en/sql-reference/sql/alter-user-add-key-pair


def key_pairs(cur: snowflake.connector.cursor.SnowflakeCursor, name: str) -> list[dict[str, object]]:
    cur.execute(f"SHOW USER KEY PAIRS FOR USER {name}")
    columns = column_names(cur)
    return [dict(zip(columns, row, strict=True)) for row in cur.fetchall()]


def column_names(cur: snowflake.connector.cursor.SnowflakeCursor) -> list[str]:
    description = cur.description
    assert description is not None
    return [c.name for c in description]


def test_show_user_key_pairs_columns(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")
    cur.execute("SHOW USER KEY PAIRS FOR USER foo")

    assert column_names(cur) == [
        "name",
        "user_name",
        "fingerprint",
        "role_scope",
        "status",
        "comment",
        "created_on",
        "created_by",
        "last_used_on",
        "expires_at",
        "rotated_to",
    ]


def test_show_user_key_pairs_without_any(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")

    assert key_pairs(cur, "foo") == []


def test_show_user_key_pairs_unknown_user(cur: snowflake.connector.cursor.SnowflakeCursor):
    with pytest.raises(ProgrammingError, match="User 'FOO' does not exist or not authorized"):
        cur.execute("SHOW USER KEY PAIRS FOR USER foo")


def test_add_key_pair(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")
    cur.execute(f"ALTER USER foo ADD KEY PAIR my_key PUBLIC_KEY = '{keys.public_key()}'")
    assert cur.fetchall() == [("Statement executed successfully.",)]

    (pair,) = key_pairs(cur, "foo")
    assert pair["name"] == "MY_KEY"
    assert pair["user_name"] == "FOO"
    assert pair["fingerprint"] == keys.FINGERPRINT
    assert pair["status"] == "ACTIVE"
    # the public key itself is never reported back, and these need a command fakesnow doesn't have
    assert (pair["role_scope"], pair["comment"], pair["expires_at"], pair["rotated_to"]) == (None, None, None, None)


def test_add_key_pair_with_optional_properties(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")
    cur.execute(
        f"""ALTER USER IF EXISTS foo ADD KEY PAIR scoped_key
        PUBLIC_KEY = '{keys.public_key()}'
        ROLE_RESTRICTION = 'example_role'
        DAYS_TO_EXPIRY = 90
        COMMENT = 'primary workload key'"""
    )

    (pair,) = key_pairs(cur, "foo")
    assert pair["role_scope"] == "example_role"
    assert pair["comment"] == "primary workload key"
    assert pair["expires_at"]


def test_add_key_pair_several_keys(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")
    cur.execute(f"ALTER USER foo ADD KEY PAIR first_key PUBLIC_KEY = '{keys.public_key()}'")
    cur.execute(f"ALTER USER foo ADD KEY PAIR second_key PUBLIC_KEY = '{keys.public_key('rsa_key_2')}'")

    assert [(p["name"], p["fingerprint"]) for p in key_pairs(cur, "foo")] == [
        ("FIRST_KEY", keys.FINGERPRINT),
        ("SECOND_KEY", keys.FINGERPRINT_2),
    ]


def test_add_key_pair_only_for_its_own_user(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")
    cur.execute("CREATE USER bar")
    cur.execute(f"ALTER USER foo ADD KEY PAIR my_key PUBLIC_KEY = '{keys.public_key()}'")

    assert key_pairs(cur, "bar") == []


def test_add_key_pair_existing_name(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")
    cur.execute(f"ALTER USER foo ADD KEY PAIR my_key PUBLIC_KEY = '{keys.public_key()}'")

    with pytest.raises(ProgrammingError, match="Object 'MY_KEY' already exists"):
        cur.execute(f"ALTER USER foo ADD KEY PAIR my_key PUBLIC_KEY = '{keys.public_key('rsa_key_2')}'")


def test_add_key_pair_reserved_name(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")

    with pytest.raises(ProgrammingError, match="'PUBLIC_KEY_1' is a reserved key pair name"):
        cur.execute(f"ALTER USER foo ADD KEY PAIR public_key_1 PUBLIC_KEY = '{keys.public_key()}'")


def test_add_key_pair_invalid_public_key(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")

    with pytest.raises(ProgrammingError, match="invalid RSA public key"):
        cur.execute("ALTER USER foo ADD KEY PAIR my_key PUBLIC_KEY = 'not a key'")


def test_add_key_pair_requires_public_key(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")

    with pytest.raises(ProgrammingError, match="ADD KEY PAIR requires PUBLIC_KEY"):
        cur.execute("ALTER USER foo ADD KEY PAIR my_key COMMENT = 'no key'")


def test_add_key_pair_days_to_expiry_must_be_positive(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")

    with pytest.raises(ProgrammingError, match=r"invalid value \[0\] for parameter 'DAYS_TO_EXPIRY'"):
        cur.execute(f"ALTER USER foo ADD KEY PAIR my_key PUBLIC_KEY = '{keys.public_key()}' DAYS_TO_EXPIRY = 0")


def test_add_key_pair_unknown_user(cur: snowflake.connector.cursor.SnowflakeCursor):
    with pytest.raises(ProgrammingError, match="User 'FOO' does not exist or not authorized"):
        cur.execute(f"ALTER USER foo ADD KEY PAIR my_key PUBLIC_KEY = '{keys.public_key()}'")


def test_add_key_pair_unknown_user_if_exists(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute(f"ALTER USER IF EXISTS foo ADD KEY PAIR my_key PUBLIC_KEY = '{keys.public_key()}'")

    assert cur.fetchall() == [("Statement executed successfully.",)]


def test_remove_key_pair(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")
    cur.execute(f"ALTER USER foo ADD KEY PAIR my_key PUBLIC_KEY = '{keys.public_key()}'")

    cur.execute("ALTER USER foo REMOVE KEY PAIR my_key")
    assert cur.fetchall() == [("Statement executed successfully.",)]

    assert key_pairs(cur, "foo") == []


def test_remove_key_pair_unknown_key(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")

    with pytest.raises(ProgrammingError, match="Key pair 'MY_KEY' does not exist or not authorized"):
        cur.execute("ALTER USER foo REMOVE KEY PAIR my_key")


def test_key_pairs_dropped_with_their_user(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")
    cur.execute(f"ALTER USER foo ADD KEY PAIR my_key PUBLIC_KEY = '{keys.public_key()}'")
    cur.execute("DROP USER foo")

    cur.execute("CREATE USER foo")
    assert key_pairs(cur, "foo") == []


def test_key_pairs_dropped_on_create_or_replace_user(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")
    cur.execute(f"ALTER USER foo ADD KEY PAIR my_key PUBLIC_KEY = '{keys.public_key()}'")

    cur.execute("CREATE OR REPLACE USER foo")

    assert key_pairs(cur, "foo") == []


def test_key_pairs_kept_when_create_or_replace_user_fails(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")
    cur.execute(f"ALTER USER foo ADD KEY PAIR my_key PUBLIC_KEY = '{keys.public_key()}'")

    with pytest.raises(ProgrammingError, match="invalid RSA public key"):
        cur.execute("CREATE OR REPLACE USER foo RSA_PUBLIC_KEY = 'not a key'")

    assert [k["name"] for k in key_pairs(cur, "foo")] == ["MY_KEY"]


def test_modify_key_pair_not_implemented(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")

    with pytest.raises(ProgrammingError, match=r"ALTER USER \.\.\. MODIFY KEY PAIR not implemented"):
        cur.execute("ALTER USER foo MODIFY KEY PAIR my_key SET DISABLED = TRUE")


def test_add_key_pair_without_user_name(cur: snowflake.connector.cursor.SnowflakeCursor):
    # snowflake defaults to the current user, which fakesnow doesn't have
    with pytest.raises(ProgrammingError, match=r"ALTER USER \.\.\. KEY PAIR without a user name"):
        cur.execute(f"ALTER USER ADD KEY PAIR my_key PUBLIC_KEY = '{keys.public_key()}'")


def test_alter_user_comment_mentioning_a_key_pair(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")
    cur.execute("ALTER USER foo SET COMMENT = 'add key pair here'")

    assert desc_user(cur, "foo")["COMMENT"] == "add key pair here"


# These statements discard the user's key pairs while the statement is still being transformed,
# which writes to _fs_global before _execute reaches the implicit DDL commit. The delete runs
# whether or not the user has any key pairs, so the user here is created without one.
@pytest.mark.xfail(reason="DuckDB rejects the transform-time write to _fs_global as a second attached database")
@pytest.mark.parametrize("statement", ["DROP USER foo", "CREATE OR REPLACE USER foo"])
def test_user_ddl_implicitly_commits_transaction_writing_another_database(
    conn: snowflake.connector.SnowflakeConnection, statement: str
):
    # snowflake implicitly commits an open transaction before DDL
    # see https://docs.snowflake.com/en/sql-reference/transactions#ddl
    with conn.cursor() as cur:
        cur.execute("CREATE OR REPLACE TABLE user_ddl_commit (id int)")
        cur.execute("CREATE USER foo")

        cur.execute("BEGIN")
        cur.execute("INSERT INTO user_ddl_commit VALUES (1)")
        cur.execute(statement)

        conn.rollback()
        assert cur.execute("SELECT count(*) FROM user_ddl_commit").fetchone() == (1,)


def test_create_user_ignore_comments(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE USER foo")

    with pytest.raises(ProgrammingError, match="Object 'FOO' already exists"):
        cur.execute("CREATE USER foo COMMENT = 'CREATE USER IF NOT EXISTS'")


def test_create_user_named_if_not_exists(cur: snowflake.connector.cursor.SnowflakeCursor):
    # a quoted name reaches the duplicate check as the words it contains, not as the clause
    cur.execute('CREATE USER "CREATE USER IF NOT EXISTS"')

    with pytest.raises(ProgrammingError, match="Object 'CREATE USER IF NOT EXISTS' already exists"):
        cur.execute('CREATE USER "CREATE USER IF NOT EXISTS"')


# Snowflake implicitly commits an open transaction before DDL, including a statement that turns
# out to be a no-op, so the IF EXISTS paths must carry the user_status marker _execute commits on.
# see https://docs.snowflake.com/en/sql-reference/transactions#ddl
@pytest.mark.parametrize(
    "noop",
    [
        "ALTER USER IF EXISTS missing SET EMAIL = 'a@example.com'",
        "DROP USER IF EXISTS missing",
        f"ALTER USER IF EXISTS missing ADD KEY PAIR my_key PUBLIC_KEY = '{keys.public_key()}'",
        "ALTER USER IF EXISTS missing REMOVE KEY PAIR my_key",
    ],
)
def test_user_ddl_noop_implicitly_commits_transaction(conn: snowflake.connector.SnowflakeConnection, noop: str):
    with conn.cursor() as cur:
        cur.execute("CREATE OR REPLACE TABLE noop_ddl_commit (id int)")

        cur.execute("BEGIN")
        cur.execute("INSERT INTO noop_ddl_commit VALUES (1)")
        cur.execute(noop)

        conn.rollback()
        assert cur.execute("SELECT count(*) FROM noop_ddl_commit").fetchone() == (1,)
