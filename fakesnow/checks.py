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

    column: Expr
    # True when Snowflake can't bind it: it only matches a column in another case. False when Snowflake
    # binds it to a column or alias that matches exactly, but DuckDB, which matches regardless of case,
    # could bind it to a different one.
    invalid: bool
    # where an invalid column is, which decides Snowflake's error: "column", "star" for one a star's EXCLUDE,
    # REPLACE or RENAME names, "using" for a JOIN's USING column, or "qualifier" for the qualifier of a t.*
    kind: str = "column"


class ColumnsOf:
    """A statement's tables' and CTEs' column names, each worked out once."""

    def __init__(self, columns_of: Callable[[exp.Table], Sequence[str] | None]) -> None:
        self._columns_of = columns_of
        self.ctes: dict[int, list[str] | None] = {}

    def __call__(self, table: exp.Table) -> Sequence[str] | None:
        return self._columns_of(table)


# a query level's sources, by name, and each one's column names, or None when they aren't known
Sources = dict[str, list[str] | None]


class _Level(NamedTuple):
    """The sources and select aliases a column can name at one level: its own query, or one it's nested in."""

    sources: Sources
    aliases: set[str]


def miscased_column(expression: Expr, table_columns: Callable[[exp.Table], Sequence[str] | None]) -> ColumnCase | None:
    """The first column whose case means DuckDB won't bind it as Snowflake does.

    `table_columns` gives a table's column names in order, exactly as stored, or None when they aren't
    known. A column is judged only when every source it could come from, at each level up to where
    it binds, is one of the shapes modelled, see _relation_columns, with its columns known; otherwise
    it's left to DuckDB, as on main. Nothing is rewritten: a column DuckDB could bind differently is
    reported rather than steered.
    """

    columns_of = ColumnsOf(table_columns)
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
                sources: Sources = {
                    name: _source_columns(source[1] if isinstance(source, tuple) else source, columns_of)
                    for name, source in named.items()
                }
                if isinstance(select := scope.expression, exp.Select):
                    # a FROM or JOIN entry that isn't a named source, eg: (VALUES (1)) in parentheses without an
                    # alias, has columns that aren't known
                    entries = [from_.this] if isinstance(from_ := select.args.get("from_"), exp.From) else []
                    entries += [join.this for join in select.args.get("joins") or []]
                    for i, flat in enumerate(flat for entry in entries for flat in _flattened(entry)):
                        if flat.alias_or_name not in sources:
                            sources[f"#{i}"] = None
                sources_by_scope[id(scope)] = sources
        return sources_by_scope[id(scope)]

    def levels(column: Expr, scope: Scope) -> list[_Level]:
        result: list[_Level] = []
        level: Scope | None = scope
        while level is not None:
            sources = dict(scope_sources(level))
            aliases: set[str] = set()
            if isinstance(level.expression, exp.Select):
                aliases = _select_aliases(column, level.expression)
            elif level is scope and isinstance(scope.expression, exp.SetOperation):
                # a set operation's ORDER BY names its output columns
                sources[""] = _query_columns(scope.expression, None, columns_of)
            result.append(_Level(sources, aliases))
            # only a subquery, a lateral, or a branch of a set operation sees the query it's in
            if level.scope_type not in (ScopeType.SUBQUERY, ScopeType.SET_OPERATION, ScopeType.UDTF):
                break
            level = level.parent
        return result

    def star_judged(column: Expr, star: exp.Star, scope: Scope) -> ColumnCase | None:
        # EXCLUDE, REPLACE and RENAME name a column of the star's sources, never a select alias
        judged = _judge(column, [_Level(_star_sources(star, scope_sources(scope)), set())])
        return judged._replace(kind="star") if judged and judged.invalid else judged

    for scope in traverse_scope(expression):
        if isinstance(scope.expression.find_ancestor(exp.Lateral), exp.Lateral):
            # a LATERAL subquery, which isn't modelled
            continue
        # scope.columns leaves out unqualified HAVING, QUALIFY and EXCLUDE columns
        for node in scope.walk():
            if isinstance(node, (exp.Column, exp.Star)) and _in_parenthesised_query_clause(node):
                # eg: (SELECT ...) ORDER BY x, which isn't checked
                continue
            if isinstance(node, exp.Column) and (visible := _join_condition_sources(node, scope.expression)):
                # a JOIN's ON sees only the sources joined so far in its comma separated FROM item, and isn't
                # judged where those aren't worked out
                if (keys := visible[0]) is not None:
                    seen = {key: names for key, names in scope_sources(scope).items() if key in keys}
                    if judged := _judge(node, [_Level(seen, set()), *levels(node, scope)[1:]]):
                        return judged
                continue
            if isinstance(node, exp.Column) and (star := _modifying_star(node)):
                if judged := star_judged(node, star, scope):
                    return judged
            elif isinstance(node, exp.Column):
                judged = _judge(
                    node,
                    levels(node, scope),
                    aliases_first=_bare_order_column(node, scope.expression),
                    alias_fallback=_alias_fallback(node, scope.expression, columns_of),
                )
                if judged:
                    return judged
            elif isinstance(node, exp.Star):
                # SELECT * REPLACE (... AS col) names a column of the star's sources
                for alias in node.args.get("replace") or []:
                    if isinstance(alias, exp.Alias) and (judged := star_judged(alias.args["alias"], node, scope)):
                        return judged
        if isinstance(select := scope.expression, exp.Select) and (
            found := _miscased_joins(
                from_.this if isinstance(from_ := select.args.get("from_"), exp.From) else None,
                select.args.get("joins"),
                scope_sources(scope),
            )
        ):
            return found
        if (
            isinstance(union := scope.expression, exp.SetOperation)
            and union.args.get("by_name")
            and (
                found := _miscased_pair(
                    _query_columns(union.this, None, columns_of), _query_columns(union.expression, None, columns_of)
                )
            )
        ):
            # UNION BY NAME matches columns regardless of case in DuckDB
            return found

    if isinstance(expression, (exp.Update, exp.Delete, exp.Merge)) and (found := _miscased_dml(expression, columns_of)):
        return found

    if (
        isinstance(expression, (exp.Insert, exp.Copy))
        and isinstance(target := expression.this, exp.Schema)
        and isinstance(target.this, exp.Table)
    ):
        target_levels = [_Level({"": _list(columns_of(target.this))}, set())]
        for identifier in target.expressions:
            if isinstance(identifier, exp.Identifier) and (judged := _judge(identifier, target_levels)):
                return judged

    return None


def _judge(
    column: Expr,
    levels: list[_Level],
    *,
    aliases_first: bool = False,
    alias_fallback: bool = False,
) -> ColumnCase | None:
    """Compare where Snowflake, matching exactly, and DuckDB, regardless of case, bind a column.

    `aliases_first` is for a bare ORDER BY column, which DuckDB binds to a select alias before a table
    column. `alias_fallback` is for a column DuckDB may bind to a select alias though a table column
    matches, see _alias_fallback.
    """
    if isinstance(column, exp.Column) and isinstance(column.this, exp.Star):
        name, qualifier = "", column.table
        if not qualifier:
            return None
    elif isinstance(column, exp.Column) and isinstance(column.this, exp.Identifier):
        name, qualifier = column.name, column.table
    elif isinstance(column, exp.Identifier):
        name, qualifier = column.name, ""
    else:
        return None

    duckdb_level = None
    for i, level in enumerate(levels):
        sources, aliases = level
        if qualifier:
            exact = [qualifier] if qualifier in sources else []
            similar = [key for key in sources if fold_case(key) == fold_case(qualifier)]
            alias_exact, alias_similar = False, []
        else:
            if any(names is None for names in sources.values()):
                # a source with unknown columns may bind it: leave it to DuckDB, unless DuckDB has already
                # bound it, in another case, in an inner query whose sources are all known
                return ColumnCase(column, invalid=False) if duckdb_level is not None else None
            exact = [key for key, names in sources.items() if name in (names or ())]
            similar = [key for key, names in sources.items() if _has_in_any_case(name, names or ())]
            alias_exact = name in aliases
            alias_similar = [alias for alias in aliases if fold_case(alias) == fold_case(name)]
            if i > 0:
                # Snowflake doesn't bind a subquery's column to the select alias of a query it's in. DuckDB
                # does, in any case, when no column of that query has the name in any case
                if alias_similar and not similar and duckdb_level is None:
                    duckdb_level = i
                alias_exact, alias_similar = False, []
        if duckdb_level is None and (similar or alias_similar):
            duckdb_level = i
        if exact or alias_exact:
            break
    else:
        if duckdb_level is None:
            return None
        # a t.* whose qualifier names no source is an unknown object rather than an invalid identifier
        return ColumnCase(column, invalid=True, kind="qualifier" if not name else "column")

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
        if not name or names is None:
            return None
        if name in names:
            # a source with two columns named alike in different cases leaves DuckDB to pick one
            return ColumnCase(column, invalid=False) if _count_in_any_case(name, names) > 1 else None
        return ColumnCase(column, invalid=True) if _has_in_any_case(name, names) else None
    if len(exact) > 1:
        # ambiguous in Snowflake too
        return None
    if exact:
        if similar != exact or _count_in_any_case(name, sources[exact[0]] or ()) > 1:
            # another source, or another of this source's columns, has it in another case
            return ColumnCase(column, invalid=False)
        # DuckDB may fall back to an alias named in another case, eg: in HAVING
        return ColumnCase(column, invalid=False) if alias_fallback and any(a != name for a in alias_similar) else None
    # bound to an alias, where DuckDB would prefer a column in another case
    return ColumnCase(column, invalid=False) if similar or len(alias_similar) > 1 else None


def _join_condition_sources(column: exp.Column, query: Expr) -> tuple[set[str] | None] | None:
    """For a column in a JOIN's ON, the names of the sources it can see: those of its comma separated FROM
    item up to and including the join, in a tuple, or (None,) when they aren't worked out, eg: in a join in
    parentheses, or one an UPDATE or DELETE has; None for a column that isn't in an ON."""
    child: Expr = column
    while (parent := child.parent) is not None and child is not query:
        if isinstance(parent, exp.Join) and child.arg_key == "on":
            break
        child = parent
    else:
        return None
    join = parent
    joins = query.args.get("joins") if isinstance(query, exp.Select) else None
    if not joins or join.parent is not query or join.arg_key != "joins" or join.index is None:
        return (None,)
    start = next((i for i in range(join.index, -1, -1) if _is_comma_join(joins[i])), None)
    from_ = query.args.get("from_")
    item = [j.this for j in joins[start : join.index + 1]] if start is not None else []
    if start is None:
        item = [from_.this if isinstance(from_, exp.From) else None, *(j.this for j in joins[: join.index + 1])]
    names = [flat.alias_or_name for entry in item if entry is not None for flat in _flattened(entry)]
    return (None,) if None in item or not all(names) else (set(names),)


def _is_comma_join(join: exp.Join) -> bool:
    """Whether a join is a comma in FROM, eg: FROM t, u, which starts a new item for the joins after it."""
    return not any(value for key, value in join.args.items() if key != "this")


def _in_parenthesised_query_clause(node: Expr) -> bool:
    """Whether a node is in a clause hung on parentheses around a query, eg: (SELECT ...) ORDER BY x, whose
    scope isn't worked out."""
    child = node
    while (parent := child.parent) is not None:
        if isinstance(parent, exp.Subquery) and child.arg_key not in ("this", "alias", "joins"):
            return True
        if (
            isinstance(parent, (exp.Order, exp.Limit, exp.Offset))
            and isinstance(parent.this, exp.Subquery)
            and child.arg_key != "this"
        ):
            # eg: EXISTS ((SELECT ...) ORDER BY x), where sqlglot wraps the ORDER BY around the parentheses
            return True
        child = parent
    return False


def _modifying_star(column: exp.Column) -> exp.Star | None:
    """The star whose EXCLUDE, or the old name in whose RENAME, a column is."""
    if isinstance(star := column.parent, exp.Star) and column.arg_key == "except_":
        return star
    if isinstance(renamed := column.parent, exp.Alias) and renamed.arg_key == "rename" and renamed.this is column:
        return renamed.parent if isinstance(renamed.parent, exp.Star) else None
    return None


def _bare_order_column(column: exp.Column, query: Expr) -> bool:
    """Whether a column is a bare ORDER BY item, which DuckDB binds to a select alias before a table column.

    Parentheses and COLLATE leave it bare; any other expression, eg: id + 0, binds the table column.
    """
    item: Expr = column
    while isinstance(item.parent, (exp.Paren, exp.Collate)) and item.arg_key == "this":
        item = item.parent
    return (
        isinstance(ordered := item.parent, exp.Ordered)
        and item.arg_key == "this"
        and isinstance(order := ordered.parent, exp.Order)
        and order.parent is query
    )


def _alias_fallback(column: exp.Column, query: Expr, columns_of: ColumnsOf) -> bool:
    """Whether DuckDB may bind a column to a select alias even though a table column matches it.

    It does so only in HAVING, for a column that isn't grouped by and isn't an aggregate's input
    (its argument, WITHIN GROUP ordering or FILTER predicate): a grouped column, an aggregate input,
    and columns in WHERE, GROUP BY, QUALIFY, the select list and ORDER BY expressions bind to the
    table column. A bare ORDER BY column is handled separately.
    """
    clause: Expr = column
    while clause.parent is not None and clause.parent is not query:
        clause = clause.parent
    aggregate = column.find_ancestor(exp.AggFunc, exp.WithinGroup, exp.Filter, exp.Select)
    if clause.arg_key != "having" or not isinstance(aggregate, exp.Select):
        return False
    # where what's grouped by isn't worked out, it's left to DuckDB
    return (grouped := _grouped_columns(query, columns_of)) is not None and fold_case(column.name) not in grouped


def _grouped_columns(query: Expr, columns_of: ColumnsOf) -> set[str] | None:
    """The names, folded as fold_case does, of the bare columns a query groups by: directly, by ordinal (into the select
    list, with its stars expanded), in ROLLUP, CUBE or GROUPING SETS, or with an empty COLLATE. Not GROUP
    BY ALL, an expression, eg: id + 0, or another collation, which DuckDB doesn't treat as grouping it. None
    when an ordinal can't be resolved, eg: past a star whose columns aren't known."""
    group = query.args.get("group")
    if not isinstance(group, exp.Group) or not isinstance(query, exp.Select):
        return set()
    projection = _projection(query, columns_of)
    names: set[str] = set()
    # the GROUP BY as written, walked without recursion: an item an ordinal selects is only looked at,
    # never walked, so a constant in it isn't taken for another ordinal
    pending: list[Expr] = [
        item
        for key in ("expressions", "rollup", "cube", "grouping_sets")
        # eg: WITH ROLLUP is a flag rather than a list
        if isinstance(items := group.args.get(key), list)
        for item in items
    ]
    while pending:
        item = _ungrouped(pending.pop())
        if isinstance(item, (exp.Rollup, exp.Cube, exp.GroupingSets, exp.Tuple)):
            pending += item.expressions
            continue
        if isinstance(item, exp.Literal) and item.is_int:
            position = int(item.name)
            if not 0 < position <= len(projection) or (selected := projection[position - 1]) is None:
                return None
            item = _ungrouped(selected.this if isinstance(selected, exp.Alias) else selected)
            if isinstance(selected, str):
                names.add(fold_case(selected))
        if isinstance(item, exp.Column):
            names.add(fold_case(item.name))
    return names


def _ungrouped(item: Expr | str | None) -> Expr | None:
    """A GROUP BY item without the parentheses and empty COLLATE that DuckDB looks through."""
    while isinstance(item, exp.Paren) or (
        isinstance(item, exp.Collate) and isinstance(item.expression, exp.Literal) and item.expression.name == ""
    ):
        item = item.this
    return item if isinstance(item, Expr) else None


def _projection(select: exp.Select, columns_of: ColumnsOf) -> list[Expr | str | None]:
    """A select list with its stars expanded into the column names they select, so that an ordinal can
    be resolved. A column a star replaces is None, and so is everything from a star that can't be expanded,
    eg: one with ILIKE or LIKE."""
    projection: list[Expr | str | None] = []
    for item in select.expressions:
        star = _plain_star(item, renames=True)
        if star is None and not _has_star(item):
            projection.append(item)
            continue
        if star is None or (expanded := _star_columns(select, item, columns_of, frozenset(), renames=True)) is None:
            # the positions of whatever follows aren't known
            return projection + [None] * len(select.expressions)
        replaced = {alias.alias for alias in star.args.get("replace") or [] if isinstance(alias, exp.Alias)}
        projection += [None if name in replaced else name for name in expanded]
    return projection


def _plain_star(item: Expr, *, renames: bool = False) -> exp.Star | None:
    """The star a select item is, eg: * or t.*, with at most EXCLUDE and REPLACE, which are modelled, and
    RENAME when `renames`, eg: for ordinals, which select a renamed column as it is."""
    star = item if isinstance(item, exp.Star) else item.this if isinstance(item, exp.Column) else None
    modelled = ("except_", "replace", "rename") if renames else ("except_", "replace")
    if not isinstance(star, exp.Star) or any(value for key, value in star.args.items() if key not in modelled):
        return None
    return star


def _has_star(item: Expr) -> bool:
    """Whether a select item expands a star, eg: * LIKE 'v%', other than as a function's argument, eg: COUNT(*),
    or inside a nested query, eg: a scalar subquery's SELECT *, which is a single column of this query."""
    for star in item.find_all(exp.Star):
        node: Expr | None = star
        while (
            node is not None
            and node is not item
            and not isinstance(node.parent, exp.Func)
            and not isinstance(node, exp.Query)
        ):
            node = node.parent
        if node is item:
            return True
    return False


def _star_sources(star: exp.Star, sources: Sources) -> Sources:
    """The sources a star expands: all of a query's, or the one a qualified star, eg: t.*, names."""
    if isinstance(qualified := star.parent, exp.Column) and qualified.table:
        return {qualified.table: sources[qualified.table]} if qualified.table in sources else {}
    return sources


def _has_in_any_case(name: str, names: Iterable[str]) -> bool:
    return fold_case(name) in {fold_case(n) for n in names}


def _count_in_any_case(name: str, names: Iterable[str]) -> int:
    return len({n for n in names if fold_case(n) == fold_case(name)})


def _select_aliases(column: Expr, select: exp.Select) -> set[str]:
    """The aliases a column can name: in the select list, only those of earlier items."""
    item: Expr = column
    while item.parent is not None and item.parent is not select:
        item = item.parent
    items = select.expressions[: item.index] if item.arg_key == "expressions" and item.index is not None else None
    return {e.alias for e in (select.expressions if items is None else items) if isinstance(e, exp.Alias)}


def _miscased_joins(first: Expr | None, joins: list[exp.Join] | None, sources: Sources) -> ColumnCase | None:
    """A JOIN ... USING column that either side has only in another case, or a NATURAL JOIN's columns
    that differ only in case, which DuckDB would match. Parenthesised joins are followed too."""
    for entry in [first, *(join.this for join in joins or [])]:
        if (
            entry is not None
            and (group := _join_group(entry)) is not None
            and (found := _miscased_joins(*group, sources))
        ):
            return found
    left = _entry_keys(first) if first is not None else []
    for join in joins or []:
        right = _entry_keys(join.this)
        if _is_comma_join(join):
            # a comma starts a new FROM item, which USING and NATURAL joins after it apply to
            left = right
            continue
        for identifier in join.args.get("using") or []:
            if not isinstance(identifier, exp.Identifier):
                continue
            for side in (left, right):
                if side and (judged := _judge(identifier, [_Level({key: sources.get(key) for key in side}, set())])):
                    return judged._replace(kind="using") if judged.invalid else judged
        if str(join.args.get("method") or "").upper() == "NATURAL":
            left_names = [sources.get(key) for key in left]
            right_names = [sources.get(key) for key in right]
            if all(names is not None for names in [*left_names, *right_names]) and (
                found := _miscased_pair(
                    [n for names in left_names for n in names or ()], [n for names in right_names for n in names or ()]
                )
            ):
                return found
        left += right
    return None


def _bare_parentheses(entry: Expr) -> bool:
    """Whether an entry is parentheses around joins or a source, with nothing else, eg: no alias or PIVOT."""
    return isinstance(entry, exp.Subquery) and _plain(entry, _GROUP_ARGS) and isinstance(entry.this, Expr)


def _join_group(entry: Expr) -> tuple[Expr, list[exp.Join]] | None:
    """For parentheses around joins, eg: (t JOIN u) or ((t JOIN u) JOIN v), the first entry and the joins to it.

    sqlglot hangs joins on the table they follow, or on the parentheses around the group before them.
    """
    if not _bare_parentheses(entry):
        return None
    first = entry.this
    joins = [*_hung_joins(first), *(entry.args.get("joins") or [])]
    return (first, joins) if joins or _join_group(first) is not None else None


def _hung_joins(node: Expr) -> list[exp.Join]:
    """The joins sqlglot hangs on a table or derived table in parentheses, eg: t in (t JOIN u); those hung on
    parentheses are the group's."""
    if _bare_parentheses(node):
        return []
    return list(node.args.get("joins") or [])


def _flattened(entry: Expr) -> list[Expr]:
    """A FROM or JOIN entry, with parentheses around it, or around joins, eg: (t) or (t JOIN u), taken off."""
    if not _bare_parentheses(entry):
        return [entry]
    first = entry.this
    if not (isinstance(first, (exp.Table, exp.Subquery)) or entry.args.get("joins")):
        # eg: a query in parentheses, (SELECT ...), which is a source of its own
        return [entry]
    joins = [*_hung_joins(first), *(entry.args.get("joins") or [])]
    return [*_flattened(first), *(e for join in joins for e in _flattened(join.this))]


def _entry_keys(entry: Expr) -> list[str]:
    """The names a FROM or JOIN entry's sources go by: those of each of the tables parentheses hold."""
    return [e.alias_or_name for e in _flattened(entry)]


def _miscased_pair(left: list[str] | None, right: list[str] | None) -> ColumnCase | None:
    """A column on one side that the other has only in another case, which DuckDB would match by name."""
    if left is None or right is None:
        return None
    for name in right:
        # eg: "n" on the right, with "n" and N on the left, which DuckDB can't tell apart either
        if any(other != name and fold_case(other) == fold_case(name) for other in left):
            return ColumnCase(exp.to_identifier(name, quoted=True), invalid=False)
    return None


def _miscased_dml(expression: exp.Update | exp.Delete | exp.Merge, columns_of: ColumnsOf) -> ColumnCase | None:
    """A column in an UPDATE's, DELETE's or MERGE's own clauses, which aren't part of any scope."""
    sources = _dml_sources(expression, columns_of)
    target = expression.this.alias_or_name if isinstance(expression.this, exp.Table) else None
    source = expression.args["using"].alias_or_name if isinstance(expression, exp.Merge) else None
    assigned, inserted = _assigned_columns(expression)
    for column in expression.find_all(exp.Column):
        if (
            column.find_ancestor(exp.Select)
            or _in_parenthesised_query_clause(column)
            or _join_condition_sources(column, expression) is not None
        ):
            # eg: a JOIN's ON in an UPDATE's FROM, which isn't checked
            continue
        if id(column) in assigned:
            # SET and INSERT name the target's columns, whatever the other sources have
            scope: Sources = {target: sources.get(target)} if target else {}
        elif id(column) in inserted:
            # a MERGE's INSERT VALUES only sees the source, there being no target row
            scope = {source: sources.get(source)} if source else {}
        else:
            scope = sources
        if judged := _judge(column, [_Level(scope, set())]):
            return judged

    for table in _dml_tables(expression):
        if isinstance(table, Expr) and (found := _miscased_joins(table, table.args.get("joins"), sources)):
            return found
    return None


def _dml_tables(expression: exp.Update | exp.Delete | exp.Merge) -> list[Expr]:
    """An UPDATE's, DELETE's or MERGE's target, then each of its FROM or USING sources."""
    tables: list[Expr] = [expression.this]
    if isinstance(from_ := expression.args.get("from_"), exp.From):
        tables.append(from_.this)
    using = expression.args.get("using")
    tables += using if isinstance(using, list) else [using] if isinstance(using, Expr) else []
    return tables


def _dml_sources(expression: exp.Update | exp.Delete | exp.Merge, columns_of: ColumnsOf) -> Sources:
    tables = [flat for table in _dml_tables(expression) for flat in _flattened(table)]
    # a comma separated list of sources is parsed as joins
    tables += [
        flat for table in list(tables) for join in table.args.get("joins") or [] for flat in _flattened(join.this)
    ]
    sources: Sources = {}
    for table in {id(table): table for table in tables}.values():
        # two entries going by one name, eg: two without one, have columns that aren't known
        name = table.alias_or_name
        sources[name] = None if name in sources else _relation_columns(table, columns_of)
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


def _source_columns(source: exp.Table | Scope | Expr | None, columns_of: ColumnsOf) -> list[str] | None:
    if not isinstance(source, Scope):
        return _relation_columns(source, columns_of)
    node = source.expression
    if isinstance(node, (exp.Lateral, exp.TableFromRows)):
        return _relation_columns(node, columns_of)
    if not isinstance(node, (exp.Query, exp.Values)):
        # eg: (t) AS x, a table in parentheses with an alias, whose columns are the table's
        wrapper = node
        while isinstance(wrapper.parent, exp.Subquery) and (wrapper is node or _plain(wrapper, _PARENTHESES_ARGS)):
            wrapper = wrapper.parent
        return _relation_columns(wrapper, columns_of) if isinstance(wrapper, exp.Subquery) else None
    # a recursive CTE's reference to itself is its first branch: its column list is the CTE's. Parentheses
    # around a branch, or the whole, are an unaliased subquery
    while isinstance(node.parent, exp.SetOperation) or (
        isinstance(node.parent, exp.Subquery) and _plain(node.parent, _PARENTHESES_ARGS)
    ):
        node = node.parent
    parent = node.parent
    if isinstance(parent, exp.Subquery):
        # a derived table: its columns are known only if it's one of the shapes modelled
        return _relation_columns(parent, columns_of)
    if isinstance(node, exp.Values):
        return _relation_columns(node, columns_of)
    alias = parent.args.get("alias") if isinstance(parent, exp.CTE) else node.args.get("alias")
    return _query_columns(node, alias, columns_of)


def _relation_columns(
    node: Expr | None, columns_of: ColumnsOf, visiting: frozenset[int] = frozenset()
) -> list[str] | None:
    """The column names of a FROM or USING entry, in order, or None when they aren't known.

    Only the shapes modelled are known: a table or CTE, with at most an alias; a derived table, or one in
    parentheses, whose query is modelled; VALUES with an alias and a column list; FLATTEN; and joins in
    parentheses of these. Anything else, eg: PIVOT, a table function other than FLATTEN, a LATERAL subquery,
    or AT/BEFORE/CHANGES, isn't known.
    """
    alias = node.args.get("alias") if isinstance(node, Expr) else None
    if isinstance(node, exp.Table):
        if not isinstance(node.this, exp.Identifier) or not _plain(node, _TABLE_ARGS):
            # eg: a table function, or a table with PIVOT, SAMPLE or AT
            return None
        if (cte := cte_named(node)) is not None:
            if id(cte) in visiting:
                # a recursive CTE's reference to itself: its anchor's columns, renamed by its column list, unless
                # the anchor reads the CTE too, which Snowflake rejects
                if -id(cte) in visiting:
                    return None
                anchor = _query_columns(_anchor(cte.this), None, columns_of, visiting | {-id(cte)})
                return _renamed(anchor, cte.args.get("alias"))
            if id(cte) not in columns_of.ctes:
                columns_of.ctes[id(cte)] = _query_columns(
                    cte.this, cte.args.get("alias"), columns_of, visiting | {id(cte)}
                )
            known = columns_of.ctes[id(cte)]
        else:
            known = _list(columns_of(node))
        return _renamed(known, alias)
    if isinstance(node, exp.Subquery) and isinstance(node.this, Expr):
        if not _plain(node, _SUBQUERY_ARGS):
            # eg: PIVOT on a derived table, or ORDER BY on one in parentheses
            return None
        if alias or (group := _join_group(node)) is None:
            inner = _unparenthesised(node.this)
            if isinstance(inner, (exp.Select, exp.SetOperation, exp.Values)):
                return _query_columns(inner, alias, columns_of, visiting)
            if isinstance(inner, exp.Table) and inner.args.get("joins"):
                # eg: an alias on joins in parentheses, which Snowflake rejects
                return None
            # a table or FLATTEN, or a derived table with an alias, in parentheses
            return _renamed(_relation_columns(inner, columns_of, visiting), alias)
        # joins in parentheses, eg: (t JOIN u), or ((t JOIN u) JOIN v)
        first, joins = group
        names = _relation_columns(first, columns_of, visiting)
        for join in joins:
            joined = _relation_columns(join.this, columns_of, visiting)
            names = None if names is None or joined is None else names + joined
        return names
    if isinstance(node, exp.Values):
        return _query_columns(node, alias, columns_of, visiting) if _plain(node, _VALUES_ARGS) else None
    if (
        isinstance(node, (exp.Lateral, exp.TableFromRows))
        and isinstance(node.this, exp.Explode)
        and _plain(node, _FLATTEN_ARGS)
    ):
        # FLATTEN, see https://docs.snowflake.com/en/sql-reference/functions/flatten#output
        return _renamed(list(FLATTEN_COLUMNS), alias)
    return None


FLATTEN_COLUMNS = ("SEQ", "KEY", "PATH", "INDEX", "VALUE", "THIS")

# the arguments of a source's shape that are modelled; anything else, eg: PIVOT, SAMPLE, AT, CHANGES or
# MATCH_RECOGNIZE, makes its columns unknown
_TABLE_ARGS = frozenset({"this", "db", "catalog", "alias", "joins"})
_SUBQUERY_ARGS = frozenset({"this", "alias", "joins"})
_PARENTHESES_ARGS = frozenset({"this"})
_GROUP_ARGS = frozenset({"this", "joins"})
_VALUES_ARGS = frozenset({"expressions", "alias"})
_FLATTEN_ARGS = frozenset({"this", "alias", "joins", "view", "outer"})


def _plain(node: Expr, modelled: frozenset[str]) -> bool:
    return all(key in modelled for key, value in node.args.items() if value)


def _anchor(query: Expr) -> Expr:
    """A recursive CTE's anchor: the first branch of its set operation."""
    query = _unparenthesised(query)
    while isinstance(query, exp.SetOperation):
        query = _unparenthesised(query.this)
    return query


def _query_columns(
    query: Expr, alias: Expr | None, columns_of: ColumnsOf, visiting: frozenset[int] = frozenset()
) -> list[str] | None:
    """A query's output column names, renamed by its alias's column list, or None when they aren't known."""
    return _renamed(_query_names(query, alias, columns_of, visiting), alias)


def _query_names(
    query: Expr, alias: Expr | None, columns_of: ColumnsOf, visiting: frozenset[int]
) -> list[str | None] | None:
    """A query's output column names, with None for one whose name isn't worked out, eg: 'a', or None when
    even how many columns it has isn't known."""
    query = _unparenthesised(query)
    if isinstance(query, exp.SetOperation) and query.args.get("by_name"):
        # the left side's columns, then those of the right side's not already there; where they match only in
        # another case, which a column could name isn't worked out
        left = _query_columns(query.this, None, columns_of, visiting)
        right = _query_columns(query.expression, None, columns_of, visiting)
        if left is None or right is None or any(name not in left and _has_in_any_case(name, left) for name in right):
            return None
        return [*left, *(name for name in right if name not in left)]
    if isinstance(query, exp.SetOperation):
        return _query_names(query.this, None, columns_of, visiting)
    if isinstance(query, exp.Values):
        # VALUES is modelled only as a FROM entry, with an alias that names all its columns; as a CTE's body,
        # Snowflake rejects it
        if isinstance(alias, exp.TableAlias) and isinstance(alias.parent, exp.CTE):
            return None
        width = len(first.expressions) if isinstance(first := seq_get(query.expressions, 0), exp.Tuple) else 0
        listed = alias.columns if isinstance(alias, exp.TableAlias) else []
        return [f"COLUMN{i + 1}" for i in range(width)] if width and len(listed) == width else None
    if not isinstance(query, exp.Select):
        return None
    names: list[str | None] = []
    for item in query.expressions:
        if _has_star(item):
            expanded = _star_columns(query, item, columns_of, visiting) if _plain_star(item) is not None else None
            if expanded is None:
                return None
            names += expanded
        else:
            names.append(_projection_name(item))
    return names


def _projection_name(item: Expr) -> str | None:
    """The name of the column a select list item selects: its alias, or a column's name, also in parentheses,
    eg: ("n"), or None for another expression, eg: 'a' or CAST(a AS INT), whose name isn't worked out."""
    if isinstance(item, exp.Alias):
        return item.alias
    while isinstance(item, exp.Paren):
        item = item.this
    return item.name if isinstance(item, exp.Column) and isinstance(item.this, exp.Identifier) else None


def _star_columns(
    select: exp.Select, star: Expr, columns_of: ColumnsOf, visiting: frozenset[int], *, renames: bool = False
) -> list[str] | None:
    """The columns a SELECT's * or qualified x.* expands to, or None when they aren't known. With
    `renames`, a RENAME is allowed and the columns keep the names they're selected by."""
    bare = _plain_star(star, renames=renames)
    if bare is None:
        # eg: ILIKE, LIKE, or RENAME but for ordinals, which aren't modelled
        return None
    entries = [from_.this] if isinstance(from_ := select.args.get("from_"), exp.From) else []
    entries += [join.this for join in select.args.get("joins") or []]
    # parentheses around entries, or joins, eg: (t JOIN u), hold the tables the star expands
    entries = [flat for entry in entries for flat in _flattened(entry)]
    if isinstance(star, exp.Column):
        entries = [entry for entry in entries if entry.alias_or_name == star.table]
    names: list[str] = []
    for entry in entries:
        if (columns := _relation_columns(entry, columns_of, visiting)) is None:
            return None
        names += columns
    excluded = {column.name for column in bare.args.get("except_") or [] if isinstance(column, exp.Column)}
    return [name for name in names if name not in excluded] if entries else None


def _unparenthesised(node: Expr) -> Expr:
    """A query without the parentheses around it, at any depth: unaliased subqueries with no joins hung on them."""
    while isinstance(node, exp.Subquery) and _plain(node, _PARENTHESES_ARGS) and isinstance(node.this, Expr):
        node = node.this
    return node


def _renamed(known: Sequence[str | None] | None, alias: Expr | None) -> list[str] | None:
    """Names renamed by an alias's column list, eg: AS x(id), which renames the leading columns, or None if
    any column's name, or how many there are, isn't known."""
    listed = [column.name for column in alias.columns] if isinstance(alias, exp.TableAlias) else []
    if known is None or len(listed) > len(known):
        return None
    names = [*listed, *known[len(listed) :]]
    return None if any(name is None for name in names) else [name for name in names if name is not None]


def _list(names: Sequence[str] | None) -> list[str] | None:
    return None if names is None else list(names)


def equal(left: exp.Identifier, right: exp.Identifier) -> bool:
    # as per https://docs.snowflake.com/en/sql-reference/identifiers-syntax#label-identifier-casing
    lid = left.this if left.quoted else left.this.upper()
    rid = right.this if right.quoted else right.this.upper()

    return lid == rid
