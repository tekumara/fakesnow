from __future__ import annotations

import os
import sys
from collections.abc import Sequence
from typing import Any

from fakesnow.expr import decode_ident


def log_sql(sql: str, params: Sequence[Any] | dict[Any, Any] | None = None) -> None:
    if (fs_debug := os.environ.get("FAKESNOW_DEBUG")) and fs_debug != "snowflake":
        decoded = decode_ident(sql)
        print(f"{decoded};{params=}" if params else f"{decoded};", file=sys.stderr)
