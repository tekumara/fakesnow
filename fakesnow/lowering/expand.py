"""DDL/DML statement expansions, CLONE rewriting, and pure CTAS column expansion."""

from __future__ import annotations

import re
import secrets
from collections.abc import Callable

import snowflake.connector.errors
import sqlglot
from sqlglot import Expr, exp

from fakesnow.temporal import reject_alter_non_literal_defaults


def alter_table_add_multiple_columns(expression: Expr) -> list[Expr]:
    """Split ALTER TABLE ADD COLUMN with multiple columns into separate statements for DuckDB."""
    if not isinstance(expression, exp.Alter):
        return [expression]

    actions = expression.args.get("actions")
    if not (
        actions
        and isinstance(actions, list)
        and all(isinstance(action, exp.ColumnDef) for action in actions)
        and len(actions) > 1
    ):
        return [expression]

    reject_alter_non_literal_defaults(actions)
    return [
        exp.Alter(
            this=expression.this.copy() if expression.this else None,
            kind=expression.args.get("kind"),
            exists=expression.args.get("exists"),
            actions=[action.copy()],
        )
        for action in actions
    ]


def create_table_autoincrement(expression: Expr) -> list[Expr]:
    """Split CREATE TABLE with AUTOINCREMENT/IDENTITY into CREATE SEQUENCE + CREATE TABLE."""
    if not (
        isinstance(expression, exp.Create)
        and expression.kind == "TABLE"
        and (schema := expression.this)
        and (table := schema.this)
        and isinstance(schema, exp.Schema)
        and isinstance(table, exp.Table)
        and (
            auto_cols := [
                cd
                for cd in (schema.expressions or [])
                if isinstance(cd, exp.ColumnDef)
                and cd.find(exp.AutoIncrementColumnConstraint, exp.GeneratedAsIdentityColumnConstraint)
            ]
        )
    ):
        return [expression]

    if len(auto_cols) > 1:
        raise NotImplementedError("Multiple AUTOINCREMENT columns")

    auto = auto_cols[0]
    col_name = auto.this.name
    table_name = table.name
    random_suffix = secrets.token_hex(4)
    safe_table = re.sub(r"[^A-Za-z0-9_]", "_", table_name)
    safe_col = re.sub(r"[^A-Za-z0-9_]", "_", col_name)
    seq_name = f"_fs_seq_{safe_table}_{safe_col}_{random_suffix}"

    start_val = "1"
    increment_val = "1"
    identity = auto.find(exp.GeneratedAsIdentityColumnConstraint)
    if identity:
        s = identity.args.get("start")
        i = identity.args.get("increment")
        if isinstance(s, exp.Literal):
            start_val = s.this
        if isinstance(i, exp.Literal):
            increment_val = i.this

    seq_stmt = sqlglot.parse_one(
        f"CREATE SEQUENCE {seq_name} START WITH {start_val} INCREMENT BY {increment_val}",
        read="duckdb",
    )

    new_create = expression.copy()
    constraint = new_create.find(exp.AutoIncrementColumnConstraint, exp.GeneratedAsIdentityColumnConstraint)
    assert constraint is not None
    constraint.replace(
        exp.DefaultColumnConstraint(
            this=exp.Anonymous(this="NEXTVAL", expressions=[exp.Literal(this=seq_name, is_string=True)])
        )
    )
    return [seq_stmt, new_create]


def insert_overwrite(expression: Expr) -> list[Expr]:
    """Expand INSERT OVERWRITE into DELETE + plain INSERT within the same transaction."""
    if not (isinstance(expression, exp.Insert) and expression.args.get("overwrite")):
        return [expression]

    target = expression.this
    table = target.this if isinstance(target, exp.Schema) else target
    insert = expression.copy()
    insert.set("overwrite", None)
    return [exp.Delete(this=table.copy()), insert]


_EXPANDERS: dict[type[Expr], Callable[[Expr], list[Expr]]] = {
    exp.Create: create_table_autoincrement,
    exp.Alter: alter_table_add_multiple_columns,
    exp.Insert: insert_overwrite,
}


def expand_statements(expression: Expr) -> list[Expr]:
    """Expand multi-step Snowflake DDL/DML statements into a sequence of DuckDB AST steps."""
    if expander := _EXPANDERS.get(type(expression)):
        return expander(expression)
    return [expression]


def create_clone(expression: Expr) -> Expr:
    """Transform CREATE TABLE ... CLONE ... to CREATE TABLE ... AS SELECT * FROM ...."""
    if (
        isinstance(expression, exp.Create)
        and str(expression.args.get("kind")).upper() == "TABLE"
        and (clone := expression.find(exp.Clone))
    ):
        return exp.Create(
            this=expression.this,
            kind="TABLE",
            replace=expression.args.get("replace"),
            exists=expression.args.get("exists"),
            properties=expression.args.get("properties"),
            expression=exp.Select(expressions=[exp.Star()], from_=exp.From(this=clone.this)),
        )
    return expression


def expand_create_table_as(expression: Expr, describe_columns: Callable[[Expr], list[str]]) -> Expr:
    """Rewrite CREATE TABLE t (col type, ...) AS SELECT ... to cast/alias each SELECT column.

    `describe_columns` is invoked only when the SELECT contains `*`, returning the column names
    produced by the SELECT query so this module stays independent of DuckDB.
    """
    if not (
        isinstance(expression, exp.Create)
        and expression.kind == "TABLE"
        and isinstance(expression.expression, (exp.Query, exp.Subquery))
        and isinstance(expression.this, exp.Schema)
        and len(expression.this.expressions) > 0
    ):
        return expression

    schema = expression.this
    create_col_defs = schema.expressions
    source_query = expression.expression
    inner = source_query.unnest() if isinstance(source_query, exp.Subquery) else source_query
    selects = inner.selects
    needs_describe = (
        not selects or any(e.is_star for e in selects) or any(u.args.get("by_name") for u in inner.find_all(exp.Union))
    )
    count = len(describe_columns(source_query)) if needs_describe else len(selects)
    if count != len(create_col_defs):
        raise snowflake.connector.errors.ProgrammingError(
            msg="SQL compilation error:\nInvalid column definition list", errno=2026, sqlstate="42601"
        )

    aliases = [exp.Identifier(this=f"_fs_c{i}", quoted=True) for i in range(len(create_col_defs))]
    sub = exp.Subquery(
        this=source_query.copy(),
        alias=exp.TableAlias(this=exp.Identifier(this="_fs_src", quoted=False), columns=aliases),
    )
    proj = [
        exp.Alias(
            this=exp.Cast(this=exp.Column(this=alias.copy()), to=col_spec.kind)
            if isinstance(col_spec, exp.ColumnDef) and col_spec.kind is not None
            else exp.Column(this=alias.copy()),
            alias=col_spec.this if isinstance(col_spec, exp.ColumnDef) else col_spec,
        )
        for alias, col_spec in zip(aliases, create_col_defs, strict=True)
    ]
    expression.set("expression", exp.Select(expressions=proj).from_(sub))
    expression.set("this", schema.this)
    return expression
