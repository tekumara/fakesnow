"""Key-pair authentication.

See https://docs.snowflake.com/en/user-guide/key-pair-auth

The server tells a rejected client no more than that its token is invalid, so the tests that pin
down why a token was rejected call fakesnow.users directly, the way snowflake keeps the reason
for SYSTEM$GET_LOGIN_FAILURE_DETAILS.
"""

import base64
import json
import time
from collections.abc import Callable, Generator, Iterator
from pathlib import Path
from typing import Any

import pytest
import snowflake.connector
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding
from duckdb import DuckDBPyConnection
from snowflake.connector.cursor import SnowflakeCursorBase
from snowflake.connector.errors import DatabaseError

import fakesnow
from fakesnow import users
from fakesnow.dbapi import connect_dbapi
from fakesnow.engine import FakeSnow
from tests import keys

ACCOUNT = "FAKESNOW"


@pytest.fixture(scope="module")
def register(fakesnow_server: dict[str, Any]) -> Generator[Any, Any, None]:
    """Register users and their public keys, on the database the server authenticates against."""
    with (
        snowflake.connector.connect(**fakesnow_server, database="db1", schema="schema1") as conn,
        conn.cursor() as cur,
    ):
        yield cur.execute


@pytest.fixture
def registered() -> Iterator[DuckDBPyConnection]:
    """A database holding JWTUSER with rsa_key registered, and KEYLESS with no key."""
    fs = FakeSnow()
    with connect_dbapi(fs) as conn, conn.cursor() as cur:
        cur.execute(f"CREATE USER jwtuser RSA_PUBLIC_KEY = '{keys.public_key()}'")
        cur.execute("CREATE USER keyless")
    yield fs.duck_conn


def connect(server: dict[str, Any], user: str, name: str = "rsa_key") -> list[tuple]:
    kwargs = {k: v for k, v in server.items() if k != "password"}
    with (
        snowflake.connector.connect(**kwargs | {"user": user}, private_key=keys.private_key(name)) as conn,
        conn.cursor() as cur,
    ):
        cur.execute("select 1")
        return cur.fetchall()


def jwt(user: str = "jwtuser", fingerprint: str = keys.FINGERPRINT, key_name: str = "rsa_key", **claims: Any) -> str:
    """Build a login JWT, so a test can vary claims the connector would never get wrong."""
    now = int(time.time())
    payload = {
        "iss": f"{ACCOUNT}.{user.upper()}.{fingerprint}",
        "sub": f"{ACCOUNT}.{user.upper()}",
        "iat": now,
        "exp": now + 60,
    } | claims
    header = claims.pop("header", {"alg": "RS256", "typ": "JWT"})

    def segment(value: dict) -> str:
        return base64.urlsafe_b64encode(json.dumps(value).encode()).decode().rstrip("=")

    signed = f"{segment(header)}.{segment(payload)}".encode()
    signature = keys.private_key_object(key_name).sign(signed, padding.PKCS1v15(), hashes.SHA256())
    return f"{signed.decode()}.{base64.urlsafe_b64encode(signature).decode().rstrip('=')}"


def reason(duck_conn: DuckDBPyConnection, token: str) -> tuple[int, str]:
    with pytest.raises(users.JwtError) as excinfo:
        users.verify_login_token(duck_conn, token)
    return excinfo.value.errno, excinfo.value.name


# Logging in through the connector, end to end.


def test_login_with_registered_key(fakesnow_server: dict[str, Any], register: Callable[[Any], Iterator[Any]]) -> None:
    register(f"CREATE OR REPLACE USER registered RSA_PUBLIC_KEY = '{keys.public_key()}'")

    assert connect(fakesnow_server, "registered") == [(1,)]


def test_login_with_login_name(fakesnow_server: dict[str, Any], register: Callable[[Any], Iterator[Any]]) -> None:
    register(f"CREATE OR REPLACE USER named LOGIN_NAME = 'named_login' RSA_PUBLIC_KEY = '{keys.public_key()}'")

    assert connect(fakesnow_server, "named_login") == [(1,)]


def test_login_with_key_registered_by_alter_user(
    fakesnow_server: dict[str, Any], register: Callable[[Any], Iterator[Any]]
) -> None:
    register("CREATE OR REPLACE USER altered")
    register(f"ALTER USER altered SET RSA_PUBLIC_KEY = '{keys.public_key()}'")

    assert connect(fakesnow_server, "altered") == [(1,)]


def test_login_with_second_registered_key(
    fakesnow_server: dict[str, Any], register: Callable[[Any], Iterator[Any]]
) -> None:
    register(
        f"CREATE OR REPLACE USER rotating RSA_PUBLIC_KEY = '{keys.public_key()}' "
        f"RSA_PUBLIC_KEY_2 = '{keys.public_key('rsa_key_2')}'"
    )

    # during a rotation both registered keys authenticate
    assert connect(fakesnow_server, "rotating") == [(1,)]
    assert connect(fakesnow_server, "rotating", "rsa_key_2") == [(1,)]


def test_login_rejects_unregistered_key(
    fakesnow_server: dict[str, Any], register: Callable[[Any], Iterator[Any]]
) -> None:
    register(f"CREATE OR REPLACE USER unregistered RSA_PUBLIC_KEY = '{keys.public_key()}'")

    with pytest.raises(DatabaseError, match="JWT token is invalid"):
        connect(fakesnow_server, "unregistered", "rsa_key_2")


def test_login_rejected_after_key_unset(
    fakesnow_server: dict[str, Any], register: Callable[[Any], Iterator[Any]]
) -> None:
    register(f"CREATE OR REPLACE USER unsetting RSA_PUBLIC_KEY = '{keys.public_key()}'")
    assert connect(fakesnow_server, "unsetting") == [(1,)]

    register("ALTER USER unsetting UNSET RSA_PUBLIC_KEY")

    with pytest.raises(DatabaseError, match="JWT token is invalid"):
        connect(fakesnow_server, "unsetting")


def test_password_login_unaffected(fakesnow_server: dict[str, Any]) -> None:
    # the key-pair checks only apply to SNOWFLAKE_JWT logins, a password login needs no user
    with (
        snowflake.connector.connect(**fakesnow_server, database="db1", schema="schema1") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("select 1")
        assert cur.fetchall() == [(1,)]


# Why a token is rejected.
def test_accepts_valid_token(registered: DuckDBPyConnection) -> None:
    assert users.verify_login_token(registered, jwt()) == "JWTUSER"


def test_rejects_signature_from_another_key(registered: DuckDBPyConnection) -> None:
    # the issuer names the registered key but the signature was made with a different private
    # key, so only verifying the signature rejects this
    assert reason(registered, jwt(key_name="rsa_key_2")) == (394306, "JWT_TOKEN_INVALID_SIGNATURE")


def test_rejects_tampered_payload(registered: DuckDBPyConnection) -> None:
    header, _payload, signature = jwt().split(".")
    forged = base64.urlsafe_b64encode(json.dumps({"iss": f"{ACCOUNT}.JWTUSER.{keys.FINGERPRINT}"}).encode())

    assert reason(registered, f"{header}.{forged.decode().rstrip('=')}.{signature}") == (
        394301,
        "JWT_TOKEN_MISSING_ISSUE_OR_EXPIRATION_TIME",
    )


def test_rejects_unregistered_fingerprint(registered: DuckDBPyConnection) -> None:
    assert reason(registered, jwt(fingerprint=keys.FINGERPRINT_2, key_name="rsa_key_2")) == (
        394304,
        "JWT_TOKEN_INVALID_PUBLIC_KEY_FINGERPRINT_MISMATCH",
    )


def test_rejects_user_without_registered_key(registered: DuckDBPyConnection) -> None:
    assert reason(registered, jwt(user="keyless")) == (394304, "JWT_TOKEN_INVALID_PUBLIC_KEY_FINGERPRINT_MISMATCH")


def test_rejects_unknown_user(registered: DuckDBPyConnection) -> None:
    assert reason(registered, jwt(user="nosuchuser")) == (394300, "JWT_TOKEN_INVALID_USER_IN_ISSUER")


def test_rejects_expired_token(registered: DuckDBPyConnection) -> None:
    expired = int(time.time()) - 30
    assert reason(registered, jwt(iat=expired - 30, exp=expired)) == (394303, "JWT_TOKEN_INVALID_EXPIRATION_TIME")


def test_rejects_token_issued_too_long_ago(registered: DuckDBPyConnection) -> None:
    # snowflake rejects a token it receives more than 60 seconds after it was issued, even
    # though the token has not expired
    issued = int(time.time()) - 120
    assert reason(registered, jwt(iat=issued, exp=issued + 600)) == (394302, "JWT_TOKEN_INVALID_ISSUE_TIME")


def test_rejects_missing_issue_time(registered: DuckDBPyConnection) -> None:
    assert reason(registered, jwt(iat=None)) == (394301, "JWT_TOKEN_MISSING_ISSUE_OR_EXPIRATION_TIME")


def test_rejects_token_issued_in_the_future(registered: DuckDBPyConnection) -> None:
    # a clock ahead of snowflake's doesn't buy a token a longer life than the issue window
    issued = int(time.time()) + 300
    assert reason(registered, jwt(iat=issued, exp=issued + 600)) == (394302, "JWT_TOKEN_INVALID_ISSUE_TIME")


@pytest.mark.parametrize("value", [float("inf"), float("-inf"), float("nan")], ids=["inf", "-inf", "nan"])
@pytest.mark.parametrize("claim", ["iat", "exp"])
def test_rejects_non_finite_time_claim(registered: DuckDBPyConnection, claim: str, value: float) -> None:
    # json admits Infinity and NaN, which compare false against every bound
    now = int(time.time())
    iat, exp = (value, now + 600) if claim == "iat" else (now, value)
    assert reason(registered, jwt(iat=iat, exp=exp)) == (
        394301,
        "JWT_TOKEN_MISSING_ISSUE_OR_EXPIRATION_TIME",
    )


def test_rejects_mismatched_issuer_and_subject(registered: DuckDBPyConnection) -> None:
    assert reason(registered, jwt(sub=f"{ACCOUNT}.SOMEONEELSE")) == (390144, "JWT_TOKEN_INVALID")


def test_rejects_unsigned_algorithm(registered: DuckDBPyConnection) -> None:
    assert reason(registered, jwt(header={"alg": "none", "typ": "JWT"})) == (394305, "JWT_TOKEN_INVALID_ALGORITHM")


def test_rejects_malformed_token(registered: DuckDBPyConnection) -> None:
    assert reason(registered, "not.a.jwt") == (390144, "JWT_TOKEN_INVALID")


def test_rejects_invalid_type_token(registered: DuckDBPyConnection) -> None:
    assert reason(registered, jwt(header={"alg": [], "typ": "JWT"})) == (394305, "JWT_TOKEN_INVALID_ALGORITHM")


# Named key pairs, which authenticate the same way as the legacy RSA_PUBLIC_KEY properties.


def test_login_with_named_key_pair(fakesnow_server: dict[str, Any], register: Callable[[Any], Iterator[Any]]) -> None:
    register("CREATE OR REPLACE USER named_pair")
    register(f"ALTER USER named_pair ADD KEY PAIR my_key PUBLIC_KEY = '{keys.public_key()}'")

    assert connect(fakesnow_server, "named_pair") == [(1,)]


def test_login_with_one_of_several_named_key_pairs(
    fakesnow_server: dict[str, Any], register: Callable[[Any], Iterator[Any]]
) -> None:
    register("CREATE OR REPLACE USER two_pairs")
    register(f"ALTER USER two_pairs ADD KEY PAIR first_key PUBLIC_KEY = '{keys.public_key()}'")
    register(f"ALTER USER two_pairs ADD KEY PAIR second_key PUBLIC_KEY = '{keys.public_key('rsa_key_2')}'")

    assert connect(fakesnow_server, "two_pairs") == [(1,)]
    assert connect(fakesnow_server, "two_pairs", "rsa_key_2") == [(1,)]


def test_login_rejected_after_key_pair_removed(
    fakesnow_server: dict[str, Any], register: Callable[[Any], Iterator[Any]]
) -> None:
    register("CREATE OR REPLACE USER removing")
    register(f"ALTER USER removing ADD KEY PAIR my_key PUBLIC_KEY = '{keys.public_key()}'")
    assert connect(fakesnow_server, "removing") == [(1,)]

    register("ALTER USER removing REMOVE KEY PAIR my_key")

    with pytest.raises(DatabaseError, match="JWT token is invalid"):
        connect(fakesnow_server, "removing")


def test_login_rejects_key_pair_of_another_user(
    fakesnow_server: dict[str, Any], register: Callable[[Any], Iterator[Any]]
) -> None:
    register("CREATE OR REPLACE USER key_owner")
    register("CREATE OR REPLACE USER key_borrower")
    register(f"ALTER USER key_owner ADD KEY PAIR my_key PUBLIC_KEY = '{keys.public_key()}'")

    with pytest.raises(DatabaseError, match="JWT token is invalid"):
        connect(fakesnow_server, "key_borrower")


def test_login_records_last_used_on(
    fakesnow_server: dict[str, Any], register: Callable[[Any], SnowflakeCursorBase]
) -> None:
    register("CREATE OR REPLACE USER tracked")
    register(f"ALTER USER tracked ADD KEY PAIR my_key PUBLIC_KEY = '{keys.public_key()}'")
    assert register("SHOW USER KEY PAIRS FOR USER tracked").fetchall()[0][8] is None

    connect(fakesnow_server, "tracked")

    assert register("SHOW USER KEY PAIRS FOR USER tracked").fetchall()[0][8] is not None


@pytest.fixture
def with_key_pair() -> Iterator[DuckDBPyConnection]:
    """A database holding PAIRUSER with rsa_key registered as the named key pair MY_KEY."""
    fs = FakeSnow()
    with connect_dbapi(fs) as conn, conn.cursor() as cur:
        cur.execute("CREATE USER pairuser")
        cur.execute(f"ALTER USER pairuser ADD KEY PAIR my_key PUBLIC_KEY = '{keys.public_key()}' DAYS_TO_EXPIRY = 1")
    yield fs.duck_conn


def test_named_key_pair_accepts_valid_token(with_key_pair: DuckDBPyConnection) -> None:
    assert users.verify_login_token(with_key_pair, jwt(user="pairuser")) == "PAIRUSER"


def test_named_key_pair_rejects_signature_from_another_key(with_key_pair: DuckDBPyConnection) -> None:
    assert reason(with_key_pair, jwt(user="pairuser", key_name="rsa_key_2")) == (
        394306,
        "JWT_TOKEN_INVALID_SIGNATURE",
    )


def test_expired_key_pair_cannot_authenticate(with_key_pair: DuckDBPyConnection) -> None:
    # DAYS_TO_EXPIRY must be at least 1, so wind the expiry back to reach an expired key pair
    with_key_pair.execute(f"UPDATE {users.KEY_PAIRS_TABLE} SET expires_at = now() - interval 1 day")

    assert reason(with_key_pair, jwt(user="pairuser")) == (
        394304,
        "JWT_TOKEN_INVALID_PUBLIC_KEY_FINGERPRINT_MISMATCH",
    )


# Persistent mode. db_path persists each user database to its own file, but _fs_global, which
# holds the account-level users and key pairs, is always attached as :memory:. The server builds
# a new FakeSnow per login whenever FAKESNOW_DB_PATH is set.
def test_login_with_key_registered_through_an_earlier_connection(tmp_path: Path) -> None:
    with fakesnow.server(session_parameters={"FAKESNOW_DB_PATH": str(tmp_path)}) as server:
        with (
            snowflake.connector.connect(**server, database="db1", schema="schema1") as conn,
            conn.cursor() as cur,
        ):
            cur.execute(f"CREATE USER persisted RSA_PUBLIC_KEY = '{keys.public_key()}'")

        assert connect(server, "persisted") == [(1,)]
