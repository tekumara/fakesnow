from __future__ import annotations

from sqlglot import Expr, exp

from fakesnow.backend import (
    decode_ident as decode_ident,
    encode_ident as encode_ident,
    sql_decode as sql_decode,
)
from fakesnow.types import Ident


def key_command(expression: Expr) -> str:
    """Identifies the key SQL command in an expression."""
    kind = expression.args.get("kind")

    if isinstance(kind, str):
        key = f"{expression.key.upper()} {kind.upper()}"
    elif isinstance(kind, exp.Var):
        key = f"{expression.key.upper()} {kind.name.upper()}"
    elif isinstance(expression, exp.Command) and isinstance(expression.this, str):
        key = expression.this.upper()
    else:
        key = expression.key.upper()

    return key


def normalise_ident(name: str) -> str:
    """Strip double quotes if present else return uppercased."""
    return Ident.parse(name).value
