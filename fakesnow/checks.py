from __future__ import annotations

from collections.abc import Callable, Collection, Mapping

from sqlglot import Expr, exp
from sqlglot.helper import seq_get
from sqlglot.optimizer.scope import Scope, traverse_scope

from fakesnow.expr import fold_case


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

    return [
        t
        for t in tables
        if isinstance(t.this, exp.Identifier) and not _is_information_schema_view(t) and cte_named(t) is None
    ]


def _is_information_schema_view(table: exp.Table) -> bool:
    """Whether a table is one of INFORMATION_SCHEMA's views, named in their case, which fakesnow provides."""
    db = table.args.get("db")
    return isinstance(db, exp.Identifier) and db.name == "INFORMATION_SCHEMA" and table.name == fold_case(table.name)


def miscased_cte_references(expression: Expr) -> list[tuple[exp.Table, bool, bool]]:
    """Table references that DuckDB, matching CTE names regardless of case, would bind to a different CTE.

    Snowflake binds a name to the CTE named exactly like it in the innermost WITH that has one, or else
    to a table; DuckDB to the innermost CTE named like it in any case. Gives each reference, whether
    Snowflake binds it to a CTE (rather than a table), and whether DuckDB evaluates it, ie: it isn't in
    a CTE that nothing DuckDB evaluates reads. A CTE's reference to itself is left to self_reading_ctes.
    """
    used: dict[int, bool] = {}
    return [
        (table, snowflake_cte is not None, _reference_evaluated_by_duckdb(table, expression, used))
        for table in expression.find_all(exp.Table)
        if self_reference(table) is None and (snowflake_cte := cte_named(table)) is not cte_named(table, duckdb=True)
    ]


def self_reference(table: exp.Table) -> exp.CTE | None:
    """The CTE a reference in its own definition names, where DuckDB doesn't take it for a recursive CTE.

    Snowflake takes such a CTE for a recursive one, where DuckDB binds the reference to another CTE so
    named in any case, or to a table.
    """
    cte = cte_named(table)
    if cte is None or _in_duckdb_recursive_term(table, cte) or not any(node is cte for node in _ancestors(table)):
        return None
    return cte


def _in_duckdb_recursive_term(table: exp.Table, cte: exp.CTE) -> bool:
    """Whether DuckDB lets a reference in a CTE's definition see the CTE itself: in a RECURSIVE WITH, when
    the CTE is a UNION (not BY NAME), in its recursive term, ie: the UNION's right side; its anchor, the
    left side, eg: the first two parts of a three-part UNION ALL, reads a table instead."""
    body = cte.this
    while isinstance(body, exp.Subquery) and isinstance(body.this, Expr):
        body = body.this
    return (
        isinstance(cte.parent, exp.With)
        and bool(cte.parent.args.get("recursive"))
        and isinstance(body, exp.Union)
        and not body.args.get("by_name")
        and isinstance(term := body.expression, Expr)
        and any(node is term for node in [table, *_ancestors(table)])
    )


def self_reading_ctes(expression: Expr) -> list[tuple[exp.Table, exp.CTE | None]]:
    """Each reference a CTE that DuckDB evaluates makes to itself, see self_reference, that DuckDB binds
    elsewhere: to an enclosing CTE named like it in another case, given with it, or to no CTE, so to a
    table if one is named like it in any case. An enclosing CTE named exactly like it is left as it is."""
    used: dict[int, bool] = {}
    return [
        (table, duckdb_cte)
        for table in expression.find_all(exp.Table)
        if (cte := self_reference(table)) is not None
        and ((duckdb_cte := cte_named(table, duckdb=True)) is None or duckdb_cte.alias != cte.alias)
        and _reference_evaluated_by_duckdb(table, expression, used)
    ]


def _reference_evaluated_by_duckdb(table: exp.Table, expression: Expr, used: dict[int, bool]) -> bool:
    """Whether DuckDB evaluates a reference: it's in no CTE, or the innermost CTE it's in is evaluated."""
    cte = next((a for a in _ancestors(table) if isinstance(a, exp.CTE)), None)
    return cte is None or _evaluated_by_duckdb(cte, expression, used)


def _evaluated_by_duckdb(cte: exp.CTE, expression: Expr, used: dict[int, bool]) -> bool:
    """Whether DuckDB evaluates a CTE: one that nothing it evaluates reads, eg: in SELECT 42, isn't bound."""
    if id(cte) not in used:
        used[id(cte)] = False  # until shown otherwise, which also ends a cycle
        used[id(cte)] = any(
            cte_named(table, duckdb=True) is cte
            and all(
                _evaluated_by_duckdb(outer, expression, used)
                for outer in _ancestors(table)
                if isinstance(outer, exp.CTE)
            )
            for table in expression.find_all(exp.Table)
            if not any(node is cte for node in _ancestors(table))
        )
    return used[id(cte)]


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
    CTE's definition sees itself only in a RECURSIVE WITH's UNION's recursive term, see
    _in_duckdb_recursive_term. A statement's target is never a CTE.
    """
    statement = table.parent.parent if isinstance(table.parent, exp.Schema) else table.parent
    if (
        not isinstance(table.this, exp.Identifier)
        or table.args.get("db")
        or table.args.get("catalog")
        or (statement is not None and statement_target(statement) is table)
    ):
        return None
    name = fold_case(table.name) if duckdb else table.name
    child: Expr = table
    node = table.parent
    while node is not None:
        if isinstance(node, exp.With) and isinstance(child, exp.CTE) and child.index is not None:
            sees_itself = not duckdb or _in_duckdb_recursive_term(table, child)
            ctes = node.expressions[: child.index + (1 if sees_itself else 0)]
        elif isinstance(with_ := node.args.get("with_"), exp.With) and child is not with_:
            ctes = with_.expressions
        else:
            ctes = []
        for cte in ctes:
            if (fold_case(cte.alias) if duckdb else cte.alias) == name:
                return cte
        child, node = node, node.parent
    return None


def miscased_column(expression: Expr, columns_of: Callable[[exp.Table], Collection[str] | None]) -> exp.Expr | None:
    """The first column a statement names in a case that matches none of its sources' columns.

    `columns_of` gives a table's column names, exactly as stored, or None when they aren't known.
    A column is only judged when every source it could come from is known: the tables, CTEs,
    subqueries and laterals in its scope, and the select's own aliases. So a name is refused only
    when it can't be anything but a column in the wrong case.
    """

    for scope in traverse_scope(expression):
        sources = {name: _source_columns(source, columns_of) for name, source in scope.sources.items()}
        if isinstance(scope.expression, exp.Select):
            # Snowflake lets WHERE, GROUP BY, HAVING and QUALIFY name a select's aliases
            sources[""] = {e.alias for e in scope.expression.expressions if isinstance(e, exp.Alias)}
        if found := _miscased(scope.columns, sources):
            return found

    if isinstance(expression, (exp.Update, exp.Delete, exp.Merge)):
        # their SET, WHERE and ON clauses aren't part of any scope
        sources = {
            source.alias_or_name: columns_of(source) if isinstance(source, exp.Table) else None
            for source in expression.find_all(exp.Table, exp.Subquery)
            if not source.find_ancestor(exp.Select)
        }
        columns = [c for c in expression.find_all(exp.Column) if not c.find_ancestor(exp.Select)]
        if found := _miscased(columns, sources):
            return found

    if (
        isinstance(expression, exp.Insert)
        and isinstance(target := expression.this, exp.Schema)
        and isinstance(target.this, exp.Table)
    ):
        identifiers = [i for i in target.expressions if isinstance(i, exp.Identifier)]
        if found := _miscased(identifiers, {"": columns_of(target.this)}):
            return found

    return None


def _source_columns(
    source: exp.Table | Scope, columns_of: Callable[[exp.Table], Collection[str] | None]
) -> set[str] | None:
    if isinstance(source, exp.Table):
        known = columns_of(source)
        return set(known) if known is not None else None
    selects = list(source.expression.named_selects) if isinstance(source.expression, exp.Query) else []
    # a star, or a source sqlglot can't name the columns of (eg: TABLE(FLATTEN(...)))
    if not selects or "*" in selects:
        return None
    parent = source.expression.parent
    alias = parent.args.get("alias") if isinstance(parent, (exp.CTE, exp.Subquery)) else None
    # a column list, eg: WITH c(id) AS (...), renames the source's leading columns
    listed = [column.name for column in alias.columns] if isinstance(alias, exp.TableAlias) else []
    return set(listed + selects[len(listed) :])


def _miscased(
    columns: Collection[exp.Column | exp.Identifier], sources: Mapping[str, Collection[str] | None]
) -> exp.Column | exp.Identifier | None:
    for column in columns:
        if isinstance(column, exp.Column):
            if not isinstance(column.this, exp.Identifier):
                continue
            candidates = [sources.get(column.table)] if column.table else list(sources.values())
        else:
            candidates = list(sources.values())
        if not candidates or any(c is None for c in candidates):
            continue
        names = {name for c in candidates for name in c or ()}
        if column.name not in names and column.name.upper() in {name.upper() for name in names}:
            return column
    return None


def equal(left: exp.Identifier, right: exp.Identifier) -> bool:
    # as per https://docs.snowflake.com/en/sql-reference/identifiers-syntax#label-identifier-casing
    lid = left.this if left.quoted else left.this.upper()
    rid = right.this if right.quoted else right.this.upper()

    return lid == rid
