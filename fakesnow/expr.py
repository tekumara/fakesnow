from __future__ import annotations

from sqlglot import Expr, exp


def key_command(expression: Expr) -> str:
    """Identifies the key SQL command in an expression.

    Useful for conditional logic that acts on specific commands.

    Args:
        expression (Expr): Expression to check.

    Returns:
        str: Command, eg: "CREATE SCHEMA", "SELECT", "SET" etc.
    """

    kind = expression.args.get("kind")

    if isinstance(kind, str):
        # eg: "DROP/CREATE SCHEMA"
        key = f"{expression.key.upper()} {kind.upper()}"
    elif isinstance(kind, exp.Var):
        # eg: "USE DATABASE/SCHEMA"
        key = f"{expression.key.upper()} {kind.name.upper()}"
    elif isinstance(expression, exp.Command) and isinstance(expression.this, str):
        # eg: "SET"
        key = expression.this.upper()
    else:
        key = expression.key.upper()

    return key


_PUA_OFFSET = 0x100000
_ASCII_LOWER = "abcdefghijklmnopqrstuvwxyz"
_PUA_LOWER = "".join(chr(_PUA_OFFSET + ord(c)) for c in _ASCII_LOWER)
_ENCODE_MAP = str.maketrans(_ASCII_LOWER, _PUA_LOWER)
_DECODE_MAP = str.maketrans(_PUA_LOWER, _ASCII_LOWER)


def encode_ident(name: str) -> str:
    """Encode ASCII lowercase letters to Plane-16 PUA so DuckDB matches them case-sensitively."""
    return name.translate(_ENCODE_MAP)


def decode_ident(name: str) -> str:
    """Decode Plane-16 PUA lowercase letters back to ASCII."""
    return name.translate(_DECODE_MAP)


def sql_decode(expr: str) -> str:
    """Return a DuckDB SQL expression that decodes PUA-encoded identifiers."""
    return f"translate({expr}, '{_PUA_LOWER}', '{_ASCII_LOWER}')"


def normalise_ident(name: str) -> str:
    """
    Strip double quotes if present else return uppercased.
    Snowflake treats quoted identifiers as case-sensitive and un-quoted identifiers as case-insensitive
    """
    if name.startswith('"') and name.endswith('"'):
        return name[1:-1]  # Strip quotes

    return name.upper()
