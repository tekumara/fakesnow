from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from typing import NamedTuple

from sqlglot import Expr, exp
from sqlglot.errors import OptimizeError
from sqlglot.helper import seq_get
from sqlglot.optimizer.scope import Scope, ScopeType, traverse_scope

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


class ColumnCase(NamedTuple):
    """A column whose case keeps fakesnow from binding it as Snowflake does."""

    column: exp.Column | exp.Identifier
    # True when Snowflake can't bind it: it only matches a column in another case. False when Snowflake
    # binds it to a column or alias that matches exactly, but DuckDB, which matches regardless of case,
    # could bind it to a different one.
    invalid: bool


# a query level's sources, by name, and each one's column names, or None when they aren't known
Sources = dict[str, list[str] | None]
# the sources and select aliases a column can name, its own query first, then each it's nested in
Levels = list[tuple[Sources, set[str]]]


def miscased_column(expression: Expr, columns_of: Callable[[exp.Table], Sequence[str] | None]) -> ColumnCase | None:
    """The first column whose case means DuckDB won't bind it as Snowflake does.

    `columns_of` gives a table's column names in order, exactly as stored, or None when they aren't
    known. A column is judged only when every source it could come from, at each level up to where
    it binds, is known; otherwise it's left to DuckDB. Nothing is rewritten: a column DuckDB could
    bind differently is reported rather than steered.
    """

    sources_by_scope: dict[int, Sources] = {}

    def scope_sources(scope: Scope) -> Sources:
        if id(scope) not in sources_by_scope:
            if scope.expression is expression and isinstance(expression, (exp.Update, exp.Delete, exp.Merge)):
                sources_by_scope[id(scope)] = _dml_sources(expression, columns_of)
            else:
                # a lateral's sources are those of the select it's in; otherwise only what's selected from,
                # not CTEs the query doesn't use
                try:
                    named = scope.sources if scope.scope_type == ScopeType.UDTF else scope.selected_sources
                except OptimizeError:
                    # eg: a duplicate alias, which fails later as it would in Snowflake
                    named = {"": None}
                sources_by_scope[id(scope)] = {
                    name: _source_columns(source[1] if isinstance(source, tuple) else source, columns_of)
                    for name, source in named.items()
                }
        return sources_by_scope[id(scope)]

    def levels(column: exp.Column, scope: Scope) -> Levels:
        result: Levels = []
        level: Scope | None = scope
        while level is not None:
            sources = dict(scope_sources(level))
            aliases: set[str] = set()
            if level is scope and isinstance(scope.expression, exp.Select):
                aliases = _select_aliases(column, scope.expression)
            elif level is scope and isinstance(scope.expression, exp.SetOperation):
                # a set operation's ORDER BY names its output columns
                sources[""] = _query_columns(scope.expression, None)
            result.append((sources, aliases))
            # only a subquery, a lateral, or a branch of a set operation sees the query it's in
            if level.scope_type not in (ScopeType.SUBQUERY, ScopeType.SET_OPERATION, ScopeType.UDTF):
                break
            level = level.parent
        return result

    for scope in traverse_scope(expression):
        # scope.columns leaves out unqualified HAVING, QUALIFY and EXCLUDE columns
        for column in scope.walk():
            if not isinstance(column, exp.Column):
                continue
            order = column.find_ancestor(exp.Order)
            aliases_first = order is not None and order.parent is scope.expression
            if judged := _judge(column, levels(column, scope), aliases_first=aliases_first):
                return judged
        if isinstance(scope.expression, exp.Select) and (
            found := _miscased_join_using(
                scope.expression.args.get("from_"), scope.expression.args.get("joins"), scope_sources(scope)
            )
        ):
            return found

    if isinstance(expression, (exp.Update, exp.Delete, exp.Merge)) and (found := _miscased_dml(expression, columns_of)):
        return found

    if (
        isinstance(expression, exp.Insert)
        and isinstance(target := expression.this, exp.Schema)
        and isinstance(target.this, exp.Table)
    ):
        levels_ = [({"": _list(columns_of(target.this))}, set[str]())]
        for identifier in target.expressions:
            if isinstance(identifier, exp.Identifier) and (judged := _judge(identifier, levels_)):
                return judged

    return None


def _judge(column: exp.Column | exp.Identifier, levels: Levels, *, aliases_first: bool = False) -> ColumnCase | None:
    """Compare where Snowflake, matching exactly, and DuckDB, regardless of case, bind a column.

    `aliases_first` is for an ORDER BY column, which DuckDB binds to a select alias before a table column.
    """
    name = column.name
    qualifier = column.table if isinstance(column, exp.Column) else ""
    if isinstance(column, exp.Column) and not isinstance(column.this, exp.Identifier):
        return None

    duckdb_level = None
    for i, (sources, aliases) in enumerate(levels):
        if qualifier:
            exact = [qualifier] if qualifier in sources else []
            similar = [key for key in sources if key.upper() == qualifier.upper()]
            alias_exact, alias_similar = False, []
        else:
            if any(names is None for names in sources.values()):
                # a source with unknown columns may bind it: leave it to DuckDB, unless DuckDB has already
                # bound it, in another case, in an inner query
                return None if duckdb_level is None else ColumnCase(column, invalid=False)
            exact = [key for key, names in sources.items() if name in (names or ())]
            similar = [key for key, names in sources.items() if _has_in_any_case(name, names or ())]
            alias_exact = name in aliases
            alias_similar = [alias for alias in aliases if alias.upper() == name.upper()]
        if duckdb_level is None and (similar or alias_similar):
            duckdb_level = i
        if exact or alias_exact:
            break
    else:
        return ColumnCase(column, invalid=True) if duckdb_level is not None else None

    if duckdb_level is not None and duckdb_level < i:
        # DuckDB binds it in an inner query, to a column named in another case
        return ColumnCase(column, invalid=False)
    if aliases_first and alias_similar and i == 0:
        # DuckDB binds the alias, as Snowflake does only when it matches exactly
        return None if alias_exact and len(alias_similar) == 1 else ColumnCase(column, invalid=False)
    if qualifier:
        if len(similar) > 1:
            return ColumnCase(column, invalid=False)
        names = sources[qualifier]
        if names is None or name in names:
            return None
        return ColumnCase(column, invalid=True) if _has_in_any_case(name, names) else None
    if len(exact) > 1:
        # ambiguous in Snowflake too
        return None
    if exact:
        # DuckDB prefers a column to an alias, as Snowflake does, but finds any column in another case
        return None if similar == exact else ColumnCase(column, invalid=False)
    # bound to an alias, where DuckDB would prefer a column in another case
    return ColumnCase(column, invalid=False) if similar or len(alias_similar) > 1 else None


def _has_in_any_case(name: str, names: Iterable[str]) -> bool:
    return name.upper() in {n.upper() for n in names}


def _select_aliases(column: exp.Column, select: exp.Select) -> set[str]:
    """The aliases a column can name: in the select list, only those of earlier items."""
    item: Expr = column
    while item.parent is not None and item.parent is not select:
        item = item.parent
    items = select.expressions[: item.index] if item.arg_key == "expressions" and item.index is not None else None
    return {e.alias for e in (select.expressions if items is None else items) if isinstance(e, exp.Alias)}


def _miscased_join_using(from_: Expr | None, joins: list[exp.Join] | None, sources: Sources) -> ColumnCase | None:
    """A JOIN ... USING column that either side has only under another case."""
    left = [from_.this.alias_or_name] if isinstance(from_, exp.From) else []
    for join in joins or []:
        right = join.this.alias_or_name
        for identifier in join.args.get("using") or []:
            if not isinstance(identifier, exp.Identifier):
                continue
            for side in (left, [right]):
                if side and (judged := _judge(identifier, [({key: sources.get(key) for key in side}, set())])):
                    return judged
        left.append(right)
    return None


def _miscased_dml(
    expression: exp.Update | exp.Delete | exp.Merge, columns_of: Callable[[exp.Table], Sequence[str] | None]
) -> ColumnCase | None:
    """A column in an UPDATE's, DELETE's or MERGE's own clauses, which aren't part of any scope."""
    sources = _dml_sources(expression, columns_of)
    target = expression.this.alias_or_name if isinstance(expression.this, exp.Table) else None
    source = expression.args["using"].alias_or_name if isinstance(expression, exp.Merge) else None
    assigned, inserted = _assigned_columns(expression)
    for column in expression.find_all(exp.Column):
        if column.find_ancestor(exp.Select):
            continue
        if id(column) in assigned:
            # SET and INSERT name the target's columns, whatever the other sources have
            scope: Sources = {target: sources.get(target)} if target else {}
        elif id(column) in inserted:
            # a MERGE's INSERT VALUES only sees the source, there being no target row
            scope = {source: sources.get(source)} if source else {}
        else:
            scope = sources
        if judged := _judge(column, [(scope, set())]):
            return judged

    for table in _dml_tables(expression):
        if judged := _miscased_join_using(exp.From(this=table), table.args.get("joins"), sources):
            return judged
    return None


def _dml_tables(expression: exp.Update | exp.Delete | exp.Merge) -> list[Expr]:
    """An UPDATE's, DELETE's or MERGE's target, then its FROM or USING sources."""
    tables: list[Expr] = [expression.this]
    if isinstance(from_ := expression.args.get("from_"), exp.From):
        tables.append(from_.this)
    using = expression.args.get("using")
    tables += using if isinstance(using, list) else [using] if isinstance(using, Expr) else []
    return tables


def _dml_sources(
    expression: exp.Update | exp.Delete | exp.Merge, columns_of: Callable[[exp.Table], Sequence[str] | None]
) -> Sources:
    tables = _dml_tables(expression)
    # a comma separated list of sources is parsed as joins
    tables += [join.this for table in list(tables) for join in table.args.get("joins") or []]
    sources: Sources = {}
    for table in tables:
        if isinstance(table, exp.Table):
            sources[table.alias_or_name] = _source_columns(table, columns_of)
        elif isinstance(table, exp.Subquery) and isinstance(table.this, exp.Query):
            sources[table.alias_or_name] = _query_columns(table.this, table.args.get("alias"))
        else:
            sources[table.alias_or_name] = None
    return sources


def _assigned_columns(expression: exp.Update | exp.Delete | exp.Merge) -> tuple[set[int], set[int]]:
    """The columns a SET or a MERGE's INSERT column list assigns, and those its INSERT VALUES names."""
    updates = [expression] if isinstance(expression, exp.Update) else []
    inserts: list[exp.Insert] = []
    if isinstance(expression, exp.Merge) and isinstance(whens := expression.args.get("whens"), exp.Whens):
        for when in whens.expressions:
            then = when.args.get("then")
            if isinstance(then, exp.Update):
                updates.append(then)
            elif isinstance(then, exp.Insert):
                inserts.append(then)
    assigned = {id(eq.this) for update in updates for eq in update.expressions if isinstance(eq, exp.EQ)}
    assigned |= {
        id(column) for insert in inserts if isinstance(insert.this, Expr) for column in insert.this.find_all(exp.Column)
    }
    inserted = {
        id(column)
        for insert in inserts
        if isinstance(insert.expression, Expr)
        for column in insert.expression.find_all(exp.Column)
    }
    return assigned, inserted


def _source_columns(
    source: exp.Table | Scope | Expr | None, columns_of: Callable[[exp.Table], Sequence[str] | None]
) -> list[str] | None:
    if isinstance(source, exp.Table):
        known = columns_of(source) if isinstance(source.this, exp.Identifier) else None
        alias = source.args.get("alias")
        # a column list, eg: FROM t AS x(id), renames the table's leading columns
        listed = [column.name for column in alias.columns] if isinstance(alias, exp.TableAlias) else []
        return None if known is None else listed + list(known[len(listed) :])
    if not isinstance(source, Scope) or not isinstance(source.expression, exp.Query):
        return None
    parent = source.expression.parent
    return _query_columns(
        source.expression, parent.args.get("alias") if isinstance(parent, (exp.CTE, exp.Subquery)) else None
    )


def _query_columns(query: exp.Query, alias: Expr | None) -> list[str] | None:
    selects = list(query.named_selects)
    # a star, or a source sqlglot can't name the columns of (eg: TABLE(FLATTEN(...)))
    if not selects or "*" in selects:
        return None
    # a column list, eg: WITH c(id) AS (...), renames the source's leading columns
    listed = [column.name for column in alias.columns] if isinstance(alias, exp.TableAlias) else []
    return listed + selects[len(listed) :]


def _list(names: Sequence[str] | None) -> list[str] | None:
    return None if names is None else list(names)


def equal(left: exp.Identifier, right: exp.Identifier) -> bool:
    # as per https://docs.snowflake.com/en/sql-reference/identifiers-syntax#label-identifier-casing
    lid = left.this if left.quoted else left.this.upper()
    rid = right.this if right.quoted else right.this.upper()

    return lid == rid
