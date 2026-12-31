"""SQL-order placeholder discovery and parameter binding for Snowflake ASTs."""

from __future__ import annotations

import re
import uuid
from collections.abc import Sequence
from typing import Any

import snowflake.connector.errors
import sqlglot
from sqlglot import Expr, exp
from sqlglot.dialects.snowflake import Snowflake

Params = Sequence[Any] | dict[Any, Any] | None


class _PlaceholderCollector(Snowflake.Generator):
    def __init__(self, prefix: str) -> None:
        super().__init__(unsupported_level=sqlglot.ErrorLevel.IGNORE)
        self._prefix = prefix

    def placeholder_sql(self, expression: exp.Placeholder) -> str:
        if isinstance(idx := expression.meta.get("_fs_ph_idx"), int):
            return f"{self._prefix}{idx}__"
        return super().placeholder_sql(expression)


def placeholders_sql_order(node: Expr) -> list[exp.Placeholder]:
    """Return placeholders in original Snowflake SQL binding order (handling WITH, DATEADD, DATEDIFF, etc.)."""
    phs = list(node.find_all(exp.Placeholder, bfs=False))
    if len(phs) <= 1:
        return phs
    for i, ph in enumerate(phs):
        ph.meta["_fs_ph_idx"] = i
    prefix = f"__fs_ph_{uuid.uuid4().hex}_"
    try:
        rendered = _PlaceholderCollector(prefix).sql(node)
    except Exception:
        return phs
    finally:
        for ph in phs:
            ph.meta.pop("_fs_ph_idx", None)
    seen = dict.fromkeys(int(m) for m in re.findall(rf"{prefix}(\d+)__", rendered))
    return [phs[i] for i in seen] if len(seen) == len(phs) else phs


def _validate_key(key: int | str) -> None:
    if isinstance(key, int) and key < 1:
        raise snowflake.connector.errors.ProgrammingError(
            msg=f"SQL compilation error:\nBind variable :{key} not set.",
            errno=2049,
            sqlstate="42601",
        )


class ParamBinder:
    """Positional, numbered, and named placeholder resolver in rendered SQL order."""

    def __init__(self, expression: Expr, params: Params) -> None:
        self._expression = expression
        self._params = params
        self._placeholders: list[tuple[exp.Placeholder, int | str]] | None = None
        self._keys: dict[int, int | str] = {}
        self._consumed: set[int] = set()

    def _ensure_indexed(self) -> list[tuple[exp.Placeholder, int | str]]:
        if self._placeholders is not None:
            return self._placeholders
        placeholders: list[tuple[exp.Placeholder, int | str]] = []
        keys: dict[int, int | str] = {}
        next_pos = 0
        for ph in placeholders_sql_order(self._expression):
            if ph.this is not None and ph.name.isascii() and ph.name.isdigit():
                key: int | str = int(ph.name)
            elif ph.this is None:
                next_pos += 1
                key = next_pos
            else:
                key = ph.name
            placeholders.append((ph, key))
            keys[id(ph)] = key
        self._placeholders = placeholders
        self._keys = keys
        return placeholders

    @property
    def placeholders(self) -> tuple[exp.Placeholder, ...]:
        return tuple(ph for ph, _ in self._ensure_indexed())

    def _lookup(self, key: int | str) -> tuple[bool, Any]:
        if isinstance(self._params, dict):
            if isinstance(key, int):
                if str(key) in self._params:
                    return True, self._params[str(key)]
                if key in self._params:
                    return True, self._params[key]
            elif key in self._params:
                return True, self._params[key]
        elif (
            isinstance(self._params, Sequence)
            and not isinstance(self._params, (str, bytes))
            and isinstance(key, int)
            and 1 <= key <= len(self._params)
        ):
            return True, self._params[key - 1]
        return False, None

    def peek(self, placeholder: exp.Placeholder) -> Any:  # noqa: ANN401
        """Return the bound value for placeholder without consuming it, or None if unbound."""
        self._ensure_indexed()
        key = self._keys.get(id(placeholder))
        if key is None or (isinstance(key, int) and key < 1):
            return None
        found, value = self._lookup(key)
        return value if found else None

    def consume(self, placeholder: exp.Placeholder) -> Any:  # noqa: ANN401
        """Consume and return the bound value for placeholder, raising on invalid or missing binds."""
        self._ensure_indexed()
        key = self._keys[id(placeholder)]
        _validate_key(key)
        self._consumed.add(id(placeholder))
        found, value = self._lookup(key)
        if found:
            return value
        raise snowflake.connector.errors.ProgrammingError(
            msg=f"Values were not provided for the following parameters: {key}",
            errno=2049,
            sqlstate="42601",
        )

    def remaining(self) -> list[Any] | dict[Any, Any] | None:
        if not self._consumed:
            phs = list(self._expression.find_all(exp.Placeholder, bfs=False))
            for ph in phs:
                if ph.this is not None and ph.name.isascii() and ph.name.isdigit():
                    _validate_key(int(ph.name))
            if self._params is None:
                return None
            if len(phs) <= 1 or not any(ph.this is None for ph in phs):
                return dict(self._params) if isinstance(self._params, dict) else list(self._params)
        elif self._params is None:
            return None
        placeholders = self._ensure_indexed()
        for _, key in placeholders:
            _validate_key(key)
        consumed_keys = {self._keys[pid] for pid in self._consumed}
        unconsumed_keys = {key for ph, key in placeholders if id(ph) not in self._consumed}
        drop_keys = consumed_keys - unconsumed_keys
        if isinstance(self._params, dict):
            for ph, key in placeholders:
                if id(ph) not in self._consumed and ph.this is None:
                    ph.set("this", str(key))
            drop_strs = {str(k) for k in drop_keys}
            return {k: v for k, v in self._params.items() if k not in drop_keys and str(k) not in drop_strs}
        kept_positions = [i + 1 for i in range(len(self._params)) if (i + 1) not in drop_keys]
        remap = {old: new for new, old in enumerate(kept_positions, start=1)}
        for ph, key in placeholders:
            if id(ph) not in self._consumed and isinstance(key, int):
                ph.set("this", str(remap.get(key, key)))
        return [self._params[pos - 1] for pos in kept_positions]
