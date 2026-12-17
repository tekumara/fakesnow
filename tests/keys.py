"""RSA key pairs for key-pair authentication tests.

Generated with the commands from https://docs.snowflake.com/en/user-guide/key-pair-auth:

    openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out rsa_key.p8 -nocrypt
    openssl rsa -in rsa_key.p8 -pubout -out rsa_key.pub

They are fixed rather than generated per run so FINGERPRINT can be asserted against the value
that page's verification pipeline produces for the same key:

    openssl rsa -pubin -in rsa_key.pub -outform DER | openssl dgst -sha256 -binary | openssl enc -base64
"""

from __future__ import annotations

from pathlib import Path

from cryptography.hazmat.primitives import serialization

KEYS_DIR = Path(__file__).parent / "fixtures" / "keys"

# SHA256: fingerprints as reported by the openssl pipeline above.
FINGERPRINT = "SHA256:Sgj8rF6m9hLuRS2OzAeI560iLKawE5h9epHF447D7fg="
FINGERPRINT_2 = "SHA256:2S2Wqzy2bxRSUCdOyelJEvAYeyl/yxFI9efMzGG2kAI="


def public_key(name: str = "rsa_key") -> str:
    """The public key as snowflake's RSA_PUBLIC_KEY takes it: base64 DER on a single line."""
    pem = (KEYS_DIR / f"{name}.pub").read_text()
    return "".join(line for line in pem.splitlines() if "-----" not in line)


def public_key_pem(name: str = "rsa_key") -> str:
    return (KEYS_DIR / f"{name}.pub").read_text()


def private_key(name: str = "rsa_key") -> bytes:
    """The private key as DER, which is what the python connector's private_key takes."""
    key = serialization.load_pem_private_key((KEYS_DIR / f"{name}.p8").read_bytes(), password=None)
    return key.private_bytes(
        serialization.Encoding.DER, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    )


def private_key_object(name: str = "rsa_key"):  # noqa: ANN201
    return serialization.load_pem_private_key((KEYS_DIR / f"{name}.p8").read_bytes(), password=None)
