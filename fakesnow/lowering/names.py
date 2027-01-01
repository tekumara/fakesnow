"""Identifier normalization, INFORMATION_SCHEMA redirection, and SELECT-alias resolution."""

from __future__ import annotations

from sqlglot import Expr, exp

_INFO_SCHEMA_VIEWS = frozenset({"COLUMNS", "TABLES", "VIEWS", "SCHEMATA", "LOAD_HISTORY", "DATABASES"})


def upper_case_unquoted_identifiers(expression: Expr) -> Expr:
    """Upper-case unquoted identifiers to match Snowflake's case-folding semantics.

    Snowflake resolves unquoted identifiers as upper case and quoted identifiers case-sensitively.
    Case-sensitive PUA encoding for quoted identifiers is deferred to FakesnowDuckDB SQL generation.
    """
    if isinstance(expression, exp.Identifier) and not expression.quoted and isinstance(expression.this, str):
        upper = expression.this.upper()
        if upper != expression.this:
            new = expression.copy()
            new.set("this", upper)
            return new
    return expression


def information_schema_fs(expression: Expr, current_schema: str | None = None) -> Expr:
    """Redirect Snowflake INFORMATION_SCHEMA views to _FS_INFORMATION_SCHEMA._FS_* views."""
    if (
        isinstance(expression, exp.Table)
        and (expression.db == "INFORMATION_SCHEMA" or (not expression.db and current_schema == "INFORMATION_SCHEMA"))
        and expression.name in _INFO_SCHEMA_VIEWS
    ):
        if not expression.alias and isinstance(expression.parent, (exp.From, exp.Join)):
            # Keep the view's own name in scope, so columns can still be qualified with it.
            expression.set("alias", exp.TableAlias(this=exp.to_identifier(expression.name)))
        expression.set("this", exp.Identifier(this=f"_FS_{expression.name}", quoted=False))
        expression.set("db", exp.Identifier(this="_FS_INFORMATION_SCHEMA", quoted=False))
    return expression


def information_schema_column(expression: Expr, current_database: str | None = None) -> Expr:
    """Strip catalog/schema from INFORMATION_SCHEMA.<view>.<column> when the view is in scope."""
    if (
        isinstance(expression, exp.Column)
        and expression.db == "INFORMATION_SCHEMA"
        and (view := expression.table) in _INFO_SCHEMA_VIEWS
    ):
        fs_view = f"_FS_{view}"
        node: Expr | None = expression.parent
        while node is not None:
            if isinstance(node, exp.Select):
                from_ = node.args.get("from_")
                sources = (
                    *([from_.this] if from_ else ()),
                    *(join.this for join in node.args.get("joins") or ()),
                )
                if any(
                    isinstance(source, exp.Table)
                    and source.db == "_FS_INFORMATION_SCHEMA"
                    and source.name == fs_view
                    and source.alias == view
                    and (not expression.catalog or (source.catalog or current_database) == expression.catalog)
                    for source in sources
                ):
                    expression.set("catalog", None)
                    expression.set("db", None)
                    break
            node = node.parent
    return expression


def alias_in_join(expression: Expr) -> Expr:
    if (
        isinstance(expression, exp.Select)
        and (aliases := {e.args.get("alias"): e for e in expression.expressions if isinstance(e, exp.Alias)})
        and (joins := expression.args.get("joins"))
    ):
        for j in joins:
            if (
                (on := j.args.get("on"))
                and (col := on.this)
                and isinstance(col, exp.Column)
                and (alias := aliases.get(col.this))
                and not col.table
            ):
                replacement = alias.this.copy()
                if isinstance(replacement, (exp.Binary, exp.Unary, exp.Between, exp.In)):
                    replacement = exp.paren(replacement, copy=False)
                col.replace(replacement)
    return expression
