"""Snowflake user key-pair authentication.

See https://docs.snowflake.com/en/user-guide/key-pair-auth

A key-pair client proves possession of its private key by signing a short-lived JWT and sending
it as the login request's TOKEN. The issuer claim names the user and the fingerprint of the
public key the signature should be checked against:

    iss = "<ACCOUNT>.<USER>.SHA256:<base64 sha256 of the public key DER>"
    sub = "<ACCOUNT>.<USER>"

Snowflake looks up that fingerprint among the public keys registered for the user, either as a
named key pair added with ALTER USER ... ADD KEY PAIR or with the legacy RSA_PUBLIC_KEY (and
RSA_PUBLIC_KEY_2) user properties, and verifies the signature with it. The key name never
appears in the token, so a named key pair and a legacy one authenticate the same way.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import math
import time
from dataclasses import dataclass
from typing import Any

import snowflake.connector.errors
from cryptography.exceptions import InvalidSignature, UnsupportedAlgorithm
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from duckdb import DuckDBPyConnection

USERS_TABLE = "_fs_global._fs_information_schema._fs_users"
KEY_PAIRS_TABLE = "_fs_global._fs_information_schema._fs_user_key_pairs"

FINGERPRINT_PREFIX = "SHA256:"

# A key-pair client must send its JWT within this many seconds of issuing it.
MAX_ISSUE_AGE_SECONDS = 60

# The only key-pair login failure snowflake reports to the client, whatever the reason.
JWT_TOKEN_INVALID = 390144

# Snowflake signs with RSASSA-PKCS1-v1_5 over one of these digests, named by the JWT alg header.
_ALGORITHMS = {"RS256": hashes.SHA256(), "RS384": hashes.SHA384(), "RS512": hashes.SHA512()}


@dataclass
class JwtError(Exception):
    """Why a login JWT was rejected.

    Snowflake reports every key-pair login failure to the client as the single error
    JWT_TOKEN_INVALID (390144) and keeps the underlying reason for the account administrator to
    retrieve with SYSTEM$GET_LOGIN_FAILURE_DETAILS, so these codes and names never reach the
    client. fakesnow logs them instead. See
    https://docs.snowflake.com/en/user-guide/key-pair-auth-troubleshooting
    """

    errno: int
    name: str


def _error(errno: int, name: str) -> JwtError:
    return JwtError(errno, name)


def invalid_public_key(reason: str) -> snowflake.connector.errors.ProgrammingError:
    return snowflake.connector.errors.ProgrammingError(
        msg=f"SQL compilation error:\ninvalid RSA public key: {reason}", errno=1003, sqlstate="42000"
    )


def normalised_public_key(value: str) -> str:
    """Return a registered public key as snowflake stores it: single-line base64 DER.

    Snowflake documents the RSA_PUBLIC_KEY value as the PEM body with the delimiters removed and
    the remaining lines joined. We also accept a whole PEM document, because rejecting one would
    be a harsher restriction than this emulator can justify. Raises if the result is not an RSA
    public key.
    """
    body = "".join(line for line in value.splitlines() if "-----" not in line).strip()
    load_public_key(body)
    return body


def load_public_key(public_key: str) -> rsa.RSAPublicKey:
    """Parse a base64 DER (SubjectPublicKeyInfo) RSA public key, raising if it is not one."""
    try:
        der = base64.b64decode(public_key, validate=True)
    except (binascii.Error, ValueError) as e:
        raise invalid_public_key("not valid base64") from e

    try:
        key = serialization.load_der_public_key(der)
    except (ValueError, UnsupportedAlgorithm) as e:
        raise invalid_public_key("not a DER-encoded public key") from e

    if not isinstance(key, rsa.RSAPublicKey):
        raise invalid_public_key(f"not an RSA key, got {type(key).__name__}")

    return key


def fingerprint(public_key: str) -> str:
    """Return the SHA256: fingerprint snowflake reports as RSA_PUBLIC_KEY_FP."""
    digest = hashlib.sha256(base64.b64decode(public_key)).digest()
    return FINGERPRINT_PREFIX + base64.b64encode(digest).decode()


def _b64url_decode(segment: str) -> bytes:
    # JWT segments are unpadded base64url.
    return base64.urlsafe_b64decode(segment + "=" * (-len(segment) % 4))


def _claims(token: str) -> tuple[dict[str, Any], dict[str, Any], bytes, bytes]:
    try:
        header_b64, payload_b64, signature_b64 = token.split(".")
        header = json.loads(_b64url_decode(header_b64))
        payload = json.loads(_b64url_decode(payload_b64))
        signature = _b64url_decode(signature_b64)
    except (ValueError, binascii.Error, UnicodeDecodeError) as e:
        raise _error(JWT_TOKEN_INVALID, "JWT_TOKEN_INVALID") from e

    if not isinstance(header, dict) or not isinstance(payload, dict):
        raise _error(JWT_TOKEN_INVALID, "JWT_TOKEN_INVALID")

    return header, payload, signature, f"{header_b64}.{payload_b64}".encode()


def _issuer_user_and_fingerprint(payload: dict[str, Any]) -> tuple[str, str]:
    """Split the issuer claim into the login name and the public key fingerprint it names."""
    issuer = payload.get("iss")
    subject = payload.get("sub")
    if not isinstance(issuer, str) or not isinstance(subject, str):
        raise _error(JWT_TOKEN_INVALID, "JWT_TOKEN_INVALID")

    qualified_user, separator, digest = issuer.partition("." + FINGERPRINT_PREFIX)
    if not separator or not digest:
        raise _error(JWT_TOKEN_INVALID, "JWT_TOKEN_INVALID")

    # The account identifier in both claims has its periods replaced with hyphens, so the only
    # period left in <ACCOUNT>.<USER> separates the two.
    if qualified_user != subject or "." not in qualified_user:
        raise _error(JWT_TOKEN_INVALID, "JWT_TOKEN_INVALID")

    _, _, user = qualified_user.partition(".")
    return user, FINGERPRINT_PREFIX + digest


def registered_keys(duck_conn: DuckDBPyConnection, login_name: str) -> tuple[str, dict[str, str]] | None:
    """Return a user's name and the public keys it can authenticate with, keyed by fingerprint.

    Returns None if no user has that login name. Login names are case insensitive, so the caller
    need not match the stored casing. Expired key pairs are left out, so they can't authenticate.
    """
    # Use a child cursor so concurrent logins don't share one duckdb connection's result state.
    cursor = duck_conn.cursor()
    rows = cursor.execute(
        f"select name, rsa_public_key_fp, rsa_public_key, rsa_public_key_2_fp, rsa_public_key_2 "
        f"from {USERS_TABLE} where upper(login_name) = ?",
        [login_name.upper()],
    ).fetchall()
    if not rows:
        return None

    name, fp, key, fp2, key2 = rows[0]
    keys = {f: k for f, k in ((fp, key), (fp2, key2)) if f and k}

    keys.update(
        cursor.execute(
            f"select fingerprint, public_key from {KEY_PAIRS_TABLE} "
            f"where user_name = ? and (expires_at is null or expires_at > now())",
            [name],
        ).fetchall()
    )
    return name, keys


def record_key_pair_use(duck_conn: DuckDBPyConnection, name: str, key_fingerprint: str) -> None:
    """Note that a named key pair has just authenticated, for SHOW USER KEY PAIRS last_used_on."""
    duck_conn.cursor().execute(
        f"update {KEY_PAIRS_TABLE} set last_used_on = now() where user_name = ? and fingerprint = ?",
        [name, key_fingerprint],
    )


def verify_login_token(duck_conn: DuckDBPyConnection, token: str) -> str:
    """Verify a key-pair login JWT and return the login name it authenticates.

    Raises JwtError if the token is malformed, expired, names an unknown user or key, or was not
    signed by the private key paired with the public key its issuer claim names.
    """
    header, payload, signature, signed = _claims(token)

    alg_key = header.get("alg", "")
    if not isinstance(alg_key, str):
        raise _error(394305, "JWT_TOKEN_INVALID_ALGORITHM")
    algorithm = _ALGORITHMS.get(alg_key)
    if not algorithm:
        raise _error(394305, "JWT_TOKEN_INVALID_ALGORITHM")

    # json admits Infinity and NaN, and every comparison against either is false, so a token
    # carrying one would slip through the window checks below rather than being caught by them.
    issued_at, expires_at = payload.get("iat"), payload.get("exp")
    if (
        not isinstance(issued_at, (int, float))
        or not isinstance(expires_at, (int, float))
        or not math.isfinite(issued_at)
        or not math.isfinite(expires_at)
    ):
        raise _error(394301, "JWT_TOKEN_MISSING_ISSUE_OR_EXPIRATION_TIME")

    now = time.time()
    if now >= expires_at:
        raise _error(394303, "JWT_TOKEN_INVALID_EXPIRATION_TIME")
    # A token issued in the future is as invalid as a stale one. Without the lower bound it
    # would authenticate until its own expiry, however far off that is.
    if not 0 <= now - issued_at <= MAX_ISSUE_AGE_SECONDS:
        raise _error(394302, "JWT_TOKEN_INVALID_ISSUE_TIME")

    login_name, key_fingerprint = _issuer_user_and_fingerprint(payload)

    user = registered_keys(duck_conn, login_name)
    if user is None:
        raise _error(394300, "JWT_TOKEN_INVALID_USER_IN_ISSUER")

    name, keys = user
    public_key = keys.get(key_fingerprint)
    if not public_key:
        raise _error(394304, "JWT_TOKEN_INVALID_PUBLIC_KEY_FINGERPRINT_MISMATCH")

    try:
        load_public_key(public_key).verify(signature, signed, padding.PKCS1v15(), algorithm)
    except (InvalidSignature, snowflake.connector.errors.ProgrammingError) as e:
        raise _error(394306, "JWT_TOKEN_INVALID_SIGNATURE") from e

    record_key_pair_use(duck_conn, name, key_fingerprint)
    return login_name
