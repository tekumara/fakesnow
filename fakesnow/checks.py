from __future__ import annotations

from sqlglot import Expr, exp
from sqlglot.helper import seq_get
from sqlglot.optimizer.scope import traverse_scope


def is_unqualified_table_expression(expression: Expr) -> tuple[bool, bool]:
    """Check whether any real table reference is missing a database or schema qualifier.

    For CTEs, we want to validate the underlying base tables, not the outer CTE
    alias itself.
    """

    no_database = False
    no_schema = False

    for table in _relevant_tables(expression):
        missing_database, missing_schema = _missing_qualifiers(table)
        no_database |= missing_database
        no_schema |= missing_schema

    return no_database, no_schema


def _relevant_tables(expression: Expr) -> list[exp.Table]:
    """Collect real tables from query scopes and statement-specific table args."""

    # `traverse_scope` lets us see the actual sources for each SELECT/CTE scope,
    # so `WITH cte AS (SELECT * FROM db.schema.table) SELECT * FROM cte` checks
    # `db.schema.table` rather than the logical `cte` name. Use `sources`
    # rather than `selected_sources`: table functions like
    # `TABLE(FLATTEN(...))` can produce anonymous sources that make
    # `selected_sources` raise `OptimizeError("Alias already used: ")`.
    tables = [
        source
        for scope in traverse_scope(expression)
        for source in scope.sources.values()
        if isinstance(source, exp.Table)
    ]

    # Non-SELECT statements like CREATE TABLE, DROP TABLE, USE SCHEMA, and SHOW
    # keep important table references in direct AST args rather than query scopes.
    this = expression.args.get("this")
    if isinstance(this, exp.Table):
        tables.append(this)
    elif isinstance(this, exp.Schema) and isinstance(this.this, exp.Table):
        tables.append(this.this)

    if isinstance(expression, exp.Drop):
        tables.extend(t for t in expression.args.get("tables") or [] if isinstance(t, exp.Table))

    if isinstance(scope := expression.args.get("scope"), exp.Table):
        tables.append(scope)

    # `USING` may point at either a real table or a CTE alias. Skip CTE names
    # here because they are logical query sources, not missing qualifiers.
    if isinstance(using := expression.args.get("using"), exp.Table) and using.name.upper() not in _cte_names(
        expression
    ):
        tables.append(using)

    return tables


def _cte_names(expression: Expr) -> set[str]:
    with_ = expression.args.get("with_")
    if not isinstance(with_, exp.With):
        return set()

    return {cte.alias_or_name.upper() for cte in with_.expressions}


def _missing_qualifiers(node: exp.Table) -> tuple[bool, bool]:
    """Apply the existing statement-specific qualification rules to one table."""

    assert node.parent, f"No parent for table expression {node.sql()}"

    if node.parent.key == "join":
        return not node.args.get("catalog"), not node.args.get("db")

    if (parent_kind := node.parent.args.get("kind")) and isinstance(parent_kind, str):
        if parent_kind.upper() == "DATABASE":
            # "CREATE/DROP DATABASE"
            no_database = False
            no_schema = False
        elif parent_kind.upper() == "SCHEMA":
            # "CREATE/DROP SCHEMA"
            no_database = not node.args.get("catalog")
            no_schema = False
        elif parent_kind.upper() in {"TABLE", "VIEW", "STAGE", "TAG", "SEQUENCE", "FILE FORMAT"}:
            # "CREATE/DROP TABLE/VIEW/STAGE/TAG/FILE FORMAT"
            no_database = not node.args.get("catalog")
            no_schema = not node.args.get("db")
        else:
            raise AssertionError(f"Unexpected parent kind: {parent_kind}")

    elif (
        node.parent.key == "use"
        and (parent_kind := node.parent.args.get("kind"))
        and isinstance(parent_kind, exp.Var)
        and parent_kind.name
    ):
        if parent_kind.name.upper() == "DATABASE":
            # "USE DATABASE"
            no_database = False
            no_schema = False
        elif parent_kind.name.upper() == "SCHEMA":
            # "USE SCHEMA"
            no_database = not node.args.get("db")
            no_schema = False
        else:
            # "USE ROLE/WAREHOUSE" and friends name a role or warehouse rather than a table,
            # so there's nothing to qualify
            no_database = False
            no_schema = False

    elif node.parent.key == "show":
        # don't require a database or schema for SHOW
        # TODO: make this more nuanced
        no_database = False
        no_schema = False
    else:
        no_database = not node.args.get("catalog")
        no_schema = not node.args.get("db")

    return no_database, no_schema


def statement_target(expression: Expr) -> exp.Table | None:
    """The table an INSERT, UPDATE, DELETE, MERGE, COPY INTO or TRUNCATE writes."""

    if isinstance(expression, exp.TruncateTable):
        # TRUNCATE IF EXISTS isn't supported, so its target isn't checked either
        this = None if expression.args.get("exists") else seq_get(expression.expressions, 0)
    elif isinstance(expression, (exp.Insert, exp.Update, exp.Delete, exp.Merge, exp.Copy)):
        this = expression.args.get("this")
    else:
        return None
    if isinstance(this, exp.Schema):
        this = this.this
    return this if isinstance(this, exp.Table) else None


def referenced_tables(expression: Expr) -> list[exp.Table]:
    """Tables a statement reads or writes, which must already exist under the name given.

    Query sources (including joins and CTE bodies) and the target of INSERT, UPDATE, DELETE, MERGE,
    COPY INTO and TRUNCATE. Not the object a CREATE, DROP, ALTER or SHOW names, nor a CREATE's LIKE
    or CLONE source, table functions, stages, CTE names or INFORMATION_SCHEMA.
    """

    tables = [
        source
        for scope in traverse_scope(expression)
        for source in scope.sources.values()
        if isinstance(source, exp.Table)
    ]

    if target := statement_target(expression):
        tables.append(target)
    if isinstance(expression, (exp.Delete, exp.Merge)):
        # each USING entry, and those joined to it, as a list of several is parsed as joins to the first;
        # a subquery's own tables are in its scope
        using = expression.args.get("using")
        seen = {id(t) for t in tables}
        for entry in using if isinstance(using, list) else [using] if isinstance(using, Expr) else []:
            joined = [entry, *(join.this for join in entry.args.get("joins") or [])]
            tables += [t for t in joined if isinstance(t, exp.Table) and id(t) not in seen and not cte_named(t)]

    return [t for t in tables if isinstance(t.this, exp.Identifier) and not _is_information_schema_view(t)]


def _is_information_schema_view(table: exp.Table) -> bool:
    """Whether a table is one of INFORMATION_SCHEMA's views, named in their case, which fakesnow provides."""
    db = table.args.get("db")
    return isinstance(db, exp.Identifier) and db.name == "INFORMATION_SCHEMA" and table.name == table.name.upper()


def miscased_cte_reference(expression: Expr) -> tuple[exp.Table, bool] | None:
    """A table reference that DuckDB, matching CTE names regardless of case, would bind to a different CTE.

    Snowflake binds a name to the CTE named exactly like it in the innermost WITH that has one, or else
    to a table; DuckDB to the innermost CTE named like it in any case. Returns the reference, and
    whether Snowflake binds it to a CTE (rather than a table).
    """
    for table in expression.find_all(exp.Table):
        if (snowflake_cte := cte_named(table)) is not cte_named(table, duckdb=True):
            return table, snowflake_cte is not None
    return None


def bind_ctes_as_snowflake(expression: Expr) -> tuple[int, str] | None:
    """Make a statement's CTEs bind as Snowflake binds them, or return Snowflake's (errno, message) for a
    recursive CTE it rejects.

    Snowflake ignores a nested CTE named exactly like one an enclosing WITH has, so a reference to the name
    reads the enclosing one, where DuckDB reads the nearest: the nested one is dropped. A CTE whose definition
    reads itself is a recursive CTE, with or without RECURSIVE, which DuckDB evaluates only with RECURSIVE:
    its WITH is made RECURSIVE when Snowflake accepts it, an anchor UNION ALL a recursive part.
    """
    for with_ in list(expression.find_all(exp.With)):
        owner = with_.parent
        for cte in list(with_.expressions):
            if owner is not None and _visible_cte(owner, owner.parent, cte.alias) is not None:
                cte.pop()
        if not with_.expressions:
            with_.pop()

    seen: set[int] = set()
    for table in list(expression.find_all(exp.Table)):
        cte = cte_named(table)
        if cte is None or id(cte) in seen or not any(node is cte for node in _ancestors(table)):
            continue
        seen.add(id(cte))
        body = _unparenthesised(cte.this)
        if not isinstance(body, exp.Union) or _reads(anchor := _unparenthesised(body.this), cte):
            return 1100, f"'{cte.alias}' is an invalid Recursive CTE"
        if body.args.get("distinct"):
            return 1102, "UNION not yet supported within a Recursive CTE"
        if isinstance(anchor, exp.Union) and not anchor.args.get("distinct"):
            return 1101, "Multiple set operators are not yet supported within a Recursive CTE"
        recursive = _unparenthesised(body.expression)
        if (
            not isinstance(anchor, (exp.Select, exp.Union))
            or not isinstance(recursive, exp.Select)
            or any(node.args.get("with_") for node in (body, anchor, recursive))
        ):
            # eg: a WITH of the CTE's own, which Snowflake's anchor doesn't see
            raise NotImplementedError(f"recursive CTE {cte.alias} of this form")
        cte.set("this", body)
        if isinstance(with_ := cte.parent, exp.With):
            with_.set("recursive", True)
    return None


def _unparenthesised(node: Expr) -> Expr:
    while isinstance(node, exp.Subquery) and not node.alias and isinstance(node.this, Expr):
        node = node.this
    return node


def _reads(node: Expr, cte: exp.CTE) -> bool:
    return any(cte_named(table) is cte for table in node.find_all(exp.Table))


def _ancestors(node: Expr) -> list[Expr]:
    ancestors = []
    while (parent := node.parent) is not None:
        ancestors.append(parent)
        node = parent
    return ancestors


def cte_named(table: exp.Table, *, duckdb: bool = False) -> exp.CTE | None:
    """The CTE a table reference names in Snowflake, or with `duckdb` in DuckDB, or None when it names a table.

    It's the innermost CTE so named that the reference can see: a CTE's definition sees the CTEs
    before it, and the query after the WITH sees them all. Snowflake matches the name exactly, and a CTE's
    definition sees itself too, taking it for a recursive CTE. DuckDB matches the name in any case, and a
    CTE's definition sees itself only when the WITH is RECURSIVE. A statement's target is never a CTE.
    Snowflake binds the outermost CTE so named, so call it after bind_ctes_as_snowflake, which drops
    the nested ones.
    """
    statement = table.parent.parent if isinstance(table.parent, exp.Schema) else table.parent
    if (
        not isinstance(table.this, exp.Identifier)
        or table.args.get("db")
        or table.args.get("catalog")
        or (statement is not None and statement_target(statement) is table)
    ):
        return None
    return _visible_cte(table, table.parent, table.name, duckdb=duckdb)


def _visible_cte(child: Expr, node: Expr | None, name: str, *, duckdb: bool = False) -> exp.CTE | None:
    """The innermost CTE named `name` that `child`, a child of `node`, can see, as cte_named."""
    if duckdb:
        name = name.upper()
    while node is not None:
        if isinstance(node, exp.With) and isinstance(child, exp.CTE) and child.index is not None:
            sees_itself = not duckdb or node.args.get("recursive")
            ctes = node.expressions[: child.index + (1 if sees_itself else 0)]
        elif isinstance(with_ := node.args.get("with_"), exp.With) and child is not with_:
            ctes = with_.expressions
        else:
            ctes = []
        for cte in ctes:
            if (cte.alias.upper() if duckdb else cte.alias) == name:
                return cte
        child, node = node, node.parent
    return None


def equal(left: exp.Identifier, right: exp.Identifier) -> bool:
    # as per https://docs.snowflake.com/en/sql-reference/identifiers-syntax#label-identifier-casing
    lid = left.this if left.quoted else left.this.upper()
    rid = right.this if right.quoted else right.this.upper()

    return lid == rid
