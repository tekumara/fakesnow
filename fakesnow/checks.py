from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from typing import NamedTuple, TypeVar

from sqlglot import Expr, exp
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
    # what it is, which decides Snowflake's error or the refusal: "column"; "qualifier" for the qualifier of
    # a t.*; "ambiguous" for a select alias given more than once; or "cte" for a reference to a CTE name that
    # nested CTEs reuse, which Snowflake and DuckDB bind to different CTEs
    kind: str = "column"


# a table's column names in order, exactly as stored, or None when they aren't known
ColumnsOf = Callable[[exp.Table], Sequence[str] | None]


# a source's column names in order, with None for a column whose name isn't known, eg: a CTE's 3 + 0
Names = list[str | None]
# a query level's sources, by name, and each one's column names, or None when none of them are known
Sources = dict[str, Names | None]


def miscased_column(expression: Expr, columns_of: ColumnsOf) -> ColumnCase | None:
    """The first column whose case means DuckDB won't bind it as Snowflake does.

    Only a small core is judged, see _Core.entries: the levels of a query that are core SELECTs and can't see an
    outer query, the column list of an INSERT or COPY INTO, and the SET and WHERE of an UPDATE or DELETE of a
    plain table with no FROM or USING. Everything else is left to DuckDB, as on main. Nothing is rewritten: a
    column DuckDB could bind differently is reported rather than steered.
    """
    if _reads_a_missing_table(expression, columns_of):
        # it fails as on main, with DuckDB's error, which Snowflake raises first
        return None
    if isinstance(expression, (exp.Insert, exp.Copy)):
        return _miscased_column_list(expression, columns_of)
    if isinstance(expression, (exp.Update, exp.Delete)):
        return _miscased_simple_write(expression, columns_of)
    if not isinstance(expression, exp.Query):
        return None

    core = _Core(columns_of)
    if (rebound := _rebound_cte(expression, core)) is not None:
        return ColumnCase(rebound, invalid=False, kind="cte")
    for scope in traverse_scope(expression):
        select = scope.expression
        if _sees_outer_query(scope) or (entries := core.entries(select)) is None:
            continue
        assert isinstance(select, exp.Select)
        if any(
            isinstance(entry, exp.Table) and core.cte(entry) is None and core.columns(entry) is None
            for entry in entries
        ):
            # one of fakesnow's own views, whose columns aren't known
            continue
        sources: Sources = {}
        for entry in entries:
            # two sources going by one name fail in Snowflake
            key = entry.alias_or_name
            sources[key] = None if key in sources else core.columns(entry)
        for node in scope.walk():
            if not isinstance(node, exp.Column) or _unjudged(node, select):
                continue
            judged = _judge(
                node,
                sources,
                _select_aliases(node, select),
                aliases_first=_bare_order_column(node, select),
                having=_having_grouping(node, select, core),
                ordering=_clause(node, select) == "order",
                outputs=core.outputs(select),
            )
            if judged and (judged.invalid or core.evaluated(select, expression)):
                # a refusal is for a different answer, so not in a CTE the statement doesn't evaluate
                return judged
    return None


def _reads_a_missing_table(expression: Expr, columns_of: ColumnsOf) -> bool:
    """Whether a statement reads a table that doesn't exist, which DuckDB then fails on: one that isn't a CTE,
    as Snowflake or DuckDB binds the name, nor one of INFORMATION_SCHEMA's views, outside a CTE that DuckDB
    doesn't read."""
    missing = [
        table
        for table in expression.find_all(exp.Table)
        if isinstance(table.this, exp.Identifier)
        and cte_named(table) is None
        and cte_named(table, duckdb=True) is None
        and not _is_information_schema_view(table)
        and columns_of(table) is None
    ]
    if not missing:
        return False
    read = _reached_ctes(expression, _duckdb_reads)
    return any(
        (cte := next((node for node in _ancestors(table) if isinstance(node, exp.CTE)), None)) is None
        or id(cte) in read
        for table in missing
    )


def _shadowed(table: exp.Table) -> bool:
    """Whether a CTE reference's name is given to more than one CTE around it, eg: a nested CTE named exactly like
    an enclosing one, which Snowflake and DuckDB bind differently, see cte_named."""
    return len(_ctes_named_around(table)) > 1


def _ctes_named_around(table: exp.Table) -> list[exp.CTE]:
    """The CTEs named exactly like a table reference that it can see, innermost first: in each WITH around it,
    a CTE's definition sees the CTEs before it, and itself, and the query after the WITH sees them all, as
    cte_named looks for them. None at all for a qualified name, eg: s.a, which names a table."""
    if not isinstance(table.this, exp.Identifier) or table.args.get("db") or table.args.get("catalog"):
        return []
    found: list[exp.CTE] = []
    child: Expr = table
    node = table.parent
    while node is not None:
        if isinstance(node, exp.With) and isinstance(child, exp.CTE) and child.index is not None:
            ctes = node.expressions[: child.index + 1]
        elif isinstance(with_ := node.args.get("with_"), exp.With) and child is not with_:
            ctes = with_.expressions
        else:
            ctes = []
        found += [cte for cte in ctes if cte.alias == table.name]
        child, node = node, node.parent
    return found


def _evaluated_ctes(expression: Expr, cte_of: Callable[[exp.Table], exp.CTE | None]) -> set[int]:
    """The CTEs, by id, that Snowflake or DuckDB evaluates, so that a binding in them can change an answer."""
    return _reached_ctes(expression, _snowflake_reads(cte_of)) | _reached_ctes(expression, _duckdb_reads)


def _snowflake_reads(cte_of: Callable[[exp.Table], exp.CTE | None]) -> Callable[[exp.Table], list[exp.CTE]]:
    def reads(table: exp.Table) -> list[exp.CTE]:
        if (cte := cte_of(table)) is None:
            return []
        # Snowflake reads the outermost CTE of a name that nested ones reuse
        named = _ctes_named_around(table)
        return [named[-1]] if len(named) > 1 else [cte]

    return reads


def _rebound_cte(expression: Expr, core: _Core) -> exp.Table | None:
    """A reference, in a level Snowflake or DuckDB evaluates, to a CTE name that nested CTEs reuse, which
    Snowflake binds to the outermost and DuckDB to the innermost it can see, so that their answers differ."""
    evaluated: set[int] | None = None
    for table in expression.find_all(exp.Table):
        if len(named := _ctes_named_around(table)) < 2 or named[-1] is cte_named(table, duckdb=True):
            continue
        if evaluated is None:
            evaluated = _evaluated_ctes(expression, core.cte)
        owner = next((node for node in _ancestors(table) if isinstance(node, exp.CTE)), None)
        if owner is None or id(owner) in evaluated:
            return table
    return None


def _duckdb_reads(table: exp.Table) -> list[exp.CTE]:
    return [cte] if (cte := cte_named(table, duckdb=True)) is not None else []


def _reached_ctes(expression: Expr, reads_of: Callable[[exp.Table], list[exp.CTE]]) -> set[int]:
    """The CTEs, by id, that a level outside any CTE reads, and those they read, in turn, as `reads_of` binds a
    reference. Worked out without recursion."""
    reads: dict[int | None, list[exp.CTE]] = {}
    for table in expression.find_all(exp.Table):
        owner = next((node for node in _ancestors(table) if isinstance(node, exp.CTE)), None)
        reads.setdefault(None if owner is None else id(owner), []).extend(reads_of(table))
    evaluated: set[int] = set()
    pending = list(reads.get(None, []))
    while pending:
        if id(cte := pending.pop()) not in evaluated:
            evaluated.add(id(cte))
            pending += reads.get(id(cte), [])
    return evaluated


def _sees_outer_query(scope: Scope) -> bool:
    """Whether a query level is within a subquery in an expression, eg: EXISTS (...), or a LATERAL, at any
    depth, so that it may name an outer query's columns, which Snowflake binds when its own sources don't
    match exactly."""
    level: Scope | None = scope
    while level is not None:
        if level.scope_type in (ScopeType.SUBQUERY, ScopeType.UDTF):
            return True
        level = level.parent
    return False


def _unjudged(column: exp.Column, select: exp.Select) -> bool:
    """Whether a column a core level's scope holds is left unjudged: in a JOIN's ON, anywhere but the SELECT
    itself, or see _not_a_column_of."""
    child: Expr = column
    while (parent := child.parent) is not None and child is not select:
        if isinstance(parent, exp.Join) and child.arg_key == "on":
            return True
        child = parent
    return child is not select or _not_a_column_of(column, select)


# unquoted names that Snowflake takes for something other than a column: a sequence's NEXTVAL, eg: s.NEXTVAL,
# DEFAULT in an UPDATE's SET, and functions called without parentheses, which sqlglot parses as columns
_NOT_COLUMNS = frozenset({"NEXTVAL", "CURRVAL"})
_KEYWORDS = frozenset(
    {
        "DEFAULT",
        "SYSDATE",
        "LOCALTIME",
        "LOCALTIMESTAMP",
        *(
            f"CURRENT_{name}"
            for name in [
                "ACCOUNT",
                "CLIENT",
                "DATABASE",
                "DATE",
                "REGION",
                "ROLE",
                "SCHEMA",
                "SESSION",
                "STATEMENT",
                "TIME",
                "TIMESTAMP",
                "TRANSACTION",
                "USER",
                "VERSION",
                "WAREHOUSE",
            ]
        ),
    }
)


def _not_a_column_of(column: exp.Column, root: Expr) -> bool:
    """Whether a column within `root` isn't judged as one of its columns: it's in a query within `root`, or in
    an ORDER BY or LIMIT on parentheses around one, eg: EXISTS ((SELECT ...) ORDER BY x), where sqlglot hangs
    the ORDER BY on the parentheses or around them; it's in a lambda, whose parameters aren't columns; or it
    isn't a column, eg: s.NEXTVAL, or DEFAULT."""
    identifier = column.this
    if (
        isinstance(identifier, exp.Identifier)
        and not identifier.quoted
        and identifier.name.upper() in (_NOT_COLUMNS if column.table else _KEYWORDS)
    ):
        return True
    child: Expr = column
    while (parent := child.parent) is not None and child is not root:
        if isinstance(parent, exp.Lambda):
            return True
        if isinstance(parent, exp.Query) and parent is not root:
            return True
        if isinstance(parent, (exp.Order, exp.Limit, exp.Offset)) and isinstance(parent.this, exp.Query):
            return True
        child = parent
    return False


# the parts of a SELECT, a table reference and a join the core takes; anything else, eg: LATERAL, PIVOT, SAMPLE,
# AT, CHANGES, MATCH_RECOGNIZE, USING, NATURAL or ASOF, puts the query level outside it
_CORE_SELECT_ARGS = frozenset(
    {
        "with_",
        "expressions",
        "distinct",
        "from_",
        "joins",
        "where",
        "group",
        "having",
        "qualify",
        "order",
        "limit",
        "offset",
    }
)
_CORE_TABLE_ARGS = frozenset({"this", "db", "catalog", "alias"})
_CORE_SUBQUERY_ARGS = frozenset({"this", "alias"})
_CORE_JOIN_ARGS = frozenset({"this", "kind", "side", "on"})


def _alias_columns(node: Expr) -> list[str]:
    alias = node.args.get("alias")
    return [column.name for column in alias.columns] if isinstance(alias, exp.TableAlias) else []


# how deep a chain of CTEs and derived tables, and how many of them in all, a statement's core is worked out
# through; past either, a SELECT is taken as outside the core and isn't judged
_MAX_DEPTH = 32
_MAX_WORK = 10_000
_T = TypeVar("_T")


class _Core:
    """Which of a statement's SELECTs are core SELECTs, and the columns of their FROM entries.

    Each SELECT is worked out once, however many times CTEs read it, and without recursing more than
    _MAX_DEPTH levels deep, so a long chain of CTEs, eg: c1 AS (SELECT ... FROM c0), c2 AS (... FROM c1), ...,
    is worked out a level at a time as the levels are judged in turn.
    """

    def __init__(self, columns_of: ColumnsOf) -> None:
        self.columns_of = columns_of
        self._entries: dict[int, list[Expr] | None] = {}
        self._outputs: dict[int, Names | None] = {}
        self._ctes: dict[int, exp.CTE | None] = {}
        self._evaluated: set[int] | None = None
        # the SELECTs being worked out, to catch a CTE that reads itself
        self._active: set[int] = set()
        self._work = 0
        self._cutoffs = 0

    def _once(self, cache: dict[int, _T | None], select: Expr, compute: Callable[[exp.Select], _T | None]) -> _T | None:
        """`compute` for a SELECT, remembered, or None for anything else, a cycle, or past the budget."""
        key = id(select)
        if key in cache:
            return cache[key]
        if not isinstance(select, exp.Select):
            return None
        if key in self._active or len(self._active) >= _MAX_DEPTH or self._work >= _MAX_WORK:
            # not remembered, nor is anything worked out from it, so that a later look from nearer
            # can still tell
            self._cutoffs += 1
            return None
        self._active.add(key)
        self._work += 1
        cutoffs = self._cutoffs
        try:
            result = compute(select)
        finally:
            self._active.discard(key)
        if self._cutoffs == cutoffs:
            cache[key] = result
        return result

    def entries(self, select: Expr) -> list[Expr] | None:
        """A core SELECT's FROM entries, or None when it isn't one.

        A core SELECT selects from tables, with at most an alias, CTEs without a column list whose bodies are
        core SELECTs, and derived tables, with an alias but no column list, whose queries are core SELECTs,
        joined by commas, CROSS JOIN, or [INNER | LEFT | RIGHT | FULL] JOIN ... ON, and selects no star with a
        modifier, eg: * EXCLUDE (x).
        """
        return self._once(self._entries, select, self._find_entries)

    def _find_entries(self, select: exp.Select) -> list[Expr] | None:
        if not _plain(select, _CORE_SELECT_ARGS):
            return None
        if isinstance(distinct := select.args.get("distinct"), exp.Distinct) and distinct.args.get("on"):
            return None
        if any((star := _star(item)) is not None and not _plain(star, frozenset()) for item in select.expressions):
            # a star with EXCLUDE, REPLACE, RENAME, ILIKE or LIKE
            return None
        entries = [from_.this] if isinstance(from_ := select.args.get("from_"), exp.From) else []
        for join in select.args.get("joins") or []:
            if (
                not _plain(join, _CORE_JOIN_ARGS)
                or join.kind not in ("", "CROSS", "INNER", "OUTER")
                or join.side not in ("", "LEFT", "RIGHT", "FULL")
            ):
                return None
            entries.append(join.this)
        return entries if all(self._core_entry(entry) for entry in entries) else None

    def _core_entry(self, entry: Expr) -> bool:
        if isinstance(entry, exp.Table):
            if (
                not isinstance(entry.this, exp.Identifier)
                or not _plain(entry, _CORE_TABLE_ARGS)
                or _alias_columns(entry)
            ):
                return False
            if (cte := self.cte(entry)) is None:
                return True
            return not _alias_columns(cte) and not _shadowed(entry) and self.entries(cte.this) is not None
        if isinstance(entry, exp.Subquery):
            return (
                bool(entry.args.get("alias"))
                and not _alias_columns(entry)
                and _plain(entry, _CORE_SUBQUERY_ARGS)
                and self.entries(entry.this) is not None
            )
        return False

    def evaluated(self, select: Expr, expression: Expr) -> bool:
        """Whether Snowflake or DuckDB evaluates a query level: it's in no CTE, or in one that a level it
        evaluates reads. Snowflake compiles a CTE nothing reads, but doesn't run it."""
        if self._evaluated is None:
            self._evaluated = _evaluated_ctes(expression, self.cte)
        cte = next((node for node in [select, *_ancestors(select)] if isinstance(node, exp.CTE)), None)
        return cte is None or id(cte) in self._evaluated

    def cte(self, table: exp.Table) -> exp.CTE | None:
        """The CTE a table reference names, see cte_named, looked up once."""
        if (key := id(table)) not in self._ctes:
            self._ctes[key] = cte_named(table)
        return self._ctes[key]

    def outputs(self, select: Expr) -> Names | None:
        """A core SELECT's output column names, see _output."""
        return self._once(self._outputs, select, self._output)

    def columns(self, entry: Expr) -> Names | None:
        """A core FROM entry's column names, or None when they aren't known: a CTE's or derived table's name
        is known for a column, an alias, and a star over known columns, and None for anything else."""
        if isinstance(entry, exp.Table):
            if (cte := self.cte(entry)) is None:
                return _list(self.columns_of(entry))
            return self._once(self._outputs, cte.this, self._output)
        if isinstance(entry, exp.Subquery):
            return self._once(self._outputs, entry.this, self._output)
        return None

    def _output(self, select: exp.Select) -> Names | None:
        """A core SELECT's output column names, with None for those that aren't known, eg: 3 + 0, or for any
        number of them, from a star over unknown columns. None when it isn't a core SELECT."""
        if (entries := self.entries(select)) is None:
            return None
        names: Names = []
        for item in select.expressions:
            if (expanded := self.star_names(item, entries)) is not None:
                names += expanded
            else:
                names.append(None if _star(item) is not None else _projection_name(item))
        return names

    def star_names(self, item: Expr, entries: list[Expr]) -> Names | None:
        """The columns a * or t.* of a core SELECT expands to, or None for anything else or when they aren't
        known."""
        if _star(item) is None:
            return None
        if isinstance(item, exp.Column):
            entries = [entry for entry in entries if entry.alias_or_name == item.table]
            if len(entries) != 1:
                return None
        names: Names = []
        for entry in entries:
            if (columns := self.columns(entry)) is None:
                return None
            names += columns
        return names if entries else None


def _star(item: Expr) -> exp.Star | None:
    """The star a select item is, * or t.*, with or without modifiers."""
    star = item.this if isinstance(item, exp.Column) else item
    return star if isinstance(star, exp.Star) else None


def _projection_name(item: Expr) -> str | None:
    """The name of the column a select list item selects: its alias, or a column's name, also in parentheses,
    eg: ("n"), or None for another expression, eg: 'a', CAST(a AS INT) or CURRENT_TIMESTAMP, whose name isn't
    worked out."""
    if isinstance(item, exp.Alias):
        return item.alias
    while isinstance(item, exp.Paren):
        item = item.this
    return item.name if isinstance(item, exp.Column) and isinstance(item.this, exp.Identifier) else None


def _miscased_column_list(expression: exp.Insert | exp.Copy, columns_of: ColumnsOf) -> ColumnCase | None:
    """A column an INSERT's or COPY INTO's column list names that its target has only in another case."""
    target = expression.this
    if not (isinstance(target, exp.Schema) and isinstance(target.this, exp.Table)):
        return None
    names = _list(columns_of(target.this))
    for identifier in target.expressions:
        if isinstance(identifier, exp.Identifier) and (judged := _judge(identifier, {"": names}, [])):
            return judged
    return None


def _miscased_simple_write(expression: exp.Update | exp.Delete, columns_of: ColumnsOf) -> ColumnCase | None:
    """A column in the SET or WHERE of an UPDATE or DELETE of a plain table, with no FROM or USING, judged
    against that table; nothing in a subquery is judged."""
    allowed = {"this", "expressions", "where"} if isinstance(expression, exp.Update) else {"this", "where"}
    target = expression.this
    if (
        not _plain(expression, frozenset(allowed))
        or not isinstance(target, exp.Table)
        or not isinstance(target.this, exp.Identifier)
        or not _plain(target, _CORE_TABLE_ARGS)
    ):
        return None
    sources: Sources = {target.alias_or_name: _list(columns_of(target))}
    for column in expression.find_all(exp.Column):
        if _not_a_column_of(column, expression):
            continue
        if judged := _judge(column, sources, []):
            return judged
    return None


def _judge(
    column: Expr,
    sources: Sources,
    aliases: list[str],
    *,
    aliases_first: bool = False,
    having: str | None = None,
    ordering: bool = False,
    outputs: Names | None = None,
) -> ColumnCase | None:
    """Compare where Snowflake, matching exactly, and DuckDB, regardless of case, bind a column of a core level.

    `aliases_first` is for a bare ORDER BY column, which DuckDB binds to a select alias before a table
    column. `having` is for a HAVING column that isn't an aggregate's input, which DuckDB binds to a select
    alias rather than a table column that isn't grouped: whether the column is "grouped", "ungrouped" or
    "unknown", see _having_grouping. Unknown grouping refuses wherever either would be a refusal.
    `ordering` is for an ORDER BY column, which Snowflake binds to an exact alias before a column, and
    `outputs` the query level's output column names, which ORDER BY names.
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
    if column.args.get("db") or column.args.get("catalog"):
        # the schema and database parts of a qualifier aren't checked
        return None

    if qualifier:
        similar = [key for key in sources if fold_case(key) == fold_case(qualifier)]
        if qualifier not in sources:
            if not similar:
                return None
            # DuckDB binds a source named in another case; a t.* whose qualifier names no source is an
            # unknown object rather than an invalid identifier
            return ColumnCase(column, invalid=True, kind="qualifier" if not name else "column")
        if len(similar) > 1:
            return ColumnCase(column, invalid=False)
        names = sources[qualifier]
        if not name or names is None:
            return None
        known = _known(names)
        if name in known:
            # a source with two columns named alike in different cases leaves DuckDB to pick one
            return ColumnCase(column, invalid=False) if _count_in_any_case(name, known) > 1 else None
        # a column whose name isn't known may be it
        return ColumnCase(column, invalid=True) if _has_in_any_case(name, known) and None not in names else None

    alias_exact = name in aliases
    alias_similar = [alias for alias in aliases if fold_case(alias) == fold_case(name)]
    known = {key: _known(names or []) for key, names in sources.items()}
    # a column whose name isn't known may be one DuckDB binds in another case
    unknown = any(names is None or None in names for names in sources.values())
    exact = [key for key, names in known.items() if name in names]
    similar = [key for key, names in known.items() if _has_in_any_case(name, names)]
    if (ordering and _known(outputs or []).count(name) > 1) or (
        aliases.count(name) > 1 and (ordering or (not exact and not unknown))
    ):
        # Snowflake binds ORDER BY to an output column, and fails where two have its name, eg: SELECT x, 1 AS x,
        # and elsewhere to an alias given more than once where no column matches
        return ColumnCase(column, invalid=True, kind="ambiguous")
    if not exact and not alias_exact:
        if unknown:
            # not judged, unless DuckDB may bind a select alias in another case, where Snowflake binds a column
            # or fails
            other_case_alias = any(alias != name for alias in alias_similar)
            return ColumnCase(column, invalid=False) if other_case_alias and (aliases_first or having) else None
        if not (similar or alias_similar):
            # one DuckDB can't bind either
            return None
        return ColumnCase(column, invalid=True)
    if aliases_first and alias_similar:
        # DuckDB binds the alias, as Snowflake does only when it matches exactly
        return None if alias_exact and len(alias_similar) == 1 else ColumnCase(column, invalid=False)
    if len(exact) > 1:
        # ambiguous in Snowflake too
        return None
    if exact:
        if similar != exact or _count_in_any_case(name, known[exact[0]]) > 1:
            # another source, or another of this source's columns, has it in another case
            return ColumnCase(column, invalid=False)
        # in HAVING, DuckDB falls back from a column that isn't grouped to an alias named in another case
        fallback = having in ("ungrouped", "unknown") and any(a != name for a in alias_similar)
        return ColumnCase(column, invalid=False) if fallback else None
    if not similar and len(alias_similar) == 1 and not (unknown and (having or ordering)):
        # a column whose name isn't known may be one in another case that DuckDB binds in HAVING or an ORDER BY
        # expression, but not elsewhere, where Snowflake binds a column before an alias too
        return None
    # bound to an alias, where DuckDB prefers a column in another case, or another alias, unless, in HAVING,
    # the column isn't grouped, so that DuckDB falls back to the alias as Snowflake binds it; a column whose name
    # isn't known may be one in another case
    return (
        None if having == "ungrouped" and len(alias_similar) == 1 and not unknown else ColumnCase(column, invalid=False)
    )


def _clause(column: exp.Column, select: Expr) -> str | None:
    """The clause of a SELECT a column is in, eg: "where" or "order"."""
    child: Expr = column
    while child.parent is not None and child.parent is not select:
        child = child.parent
    return child.arg_key if child.parent is select else None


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


def _having_grouping(column: exp.Column, query: Expr, core: _Core) -> str | None:
    """For a HAVING column that isn't an aggregate's input (its argument, WITHIN GROUP ordering or FILTER
    predicate), whether the query groups by a column of its name: "grouped", "ungrouped", or "unknown" where
    that isn't worked out, eg: GROUP BY ALL. None elsewhere, where DuckDB binds a table column before an alias,
    as in WHERE, GROUP BY, QUALIFY, the select list and ORDER BY expressions. A bare ORDER BY column is
    handled separately.
    """
    clause: Expr = column
    while clause.parent is not None and clause.parent is not query:
        clause = clause.parent
    aggregate = column.find_ancestor(exp.AggFunc, exp.WithinGroup, exp.Filter, exp.Select)
    if clause.arg_key != "having" or not isinstance(aggregate, exp.Select):
        return None
    group = query.args.get("group")
    if isinstance(group, exp.Group) and group.args.get("all") and isinstance(query, exp.Select):
        # GROUP BY ALL groups by the select items without an aggregate, which DuckDB 2.0.0 and 2.0.1 take
        # differently, so a name is ungrouped only when no such item names it in any case
        return "unknown" if _may_be_grouped_by_all(column.name, query) else "ungrouped"
    if (grouped := _grouped_columns(query, core)) is None:
        return "unknown"
    return "grouped" if fold_case(column.name) in grouped else "ungrouped"


def _may_be_grouped_by_all(name: str, select: exp.Select) -> bool:
    """Whether GROUP BY ALL may group by a column of a name: a select item is a star, or, with or without an
    alias, the column itself in any case, also in parentheses or with an empty COLLATE. An item that's another
    expression, eg: id + 0, is grouped by as a whole."""
    for item in select.expressions:
        selected = _ungrouped(item.this if isinstance(item, exp.Alias) else item)
        if _star(item) is not None or (isinstance(selected, exp.Column) and _alike(selected.name, name)):
            return True
    return False


def _grouped_columns(query: Expr, core: _Core) -> set[str] | None:
    """The names, folded as fold_case does, of the bare columns a query groups by: directly, by ordinal (into
    the select list, with its stars expanded), by a select alias of a bare column, in ROLLUP, CUBE or GROUPING
    SETS, or with an empty COLLATE. Not an expression, eg: id + 0, or another collation, which DuckDB doesn't
    treat as grouping it. None when they aren't worked out: GROUP BY ALL, or an ordinal or alias that can't be
    resolved, eg: past a star whose columns aren't known."""
    group = query.args.get("group")
    if not isinstance(group, exp.Group) or not isinstance(query, exp.Select):
        return set()
    if group.args.get("all"):
        # which columns GROUP BY ALL groups by isn't worked out
        return None
    projection = _projection(query, core)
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
        elif isinstance(item, exp.Column) and not item.table:
            # a name that isn't a column may be a select alias, eg: SELECT id AS k ... GROUP BY k
            resolved, aliased = _group_by_alias(item, query, core)
            if not resolved:
                return None
            item = aliased or item
        if isinstance(item, exp.Column):
            names.add(fold_case(item.name))
    return names


def _group_by_alias(column: exp.Column, select: exp.Select, core: _Core) -> tuple[bool, Expr | None]:
    """Whether DuckDB's binding of a bare GROUP BY name is known, and the expression of the select alias it
    names, or None when it names a column.

    Like Snowflake, DuckDB takes a column before a select alias, but matches either regardless of case, so the
    name is an alias only when no source has a column of its name in any case. Unknown when a source's
    columns aren't known, when two aliases match it, or for an alias of a COLLATE.
    """
    aliases = [item for item in select.expressions if isinstance(item, exp.Alias) and _alike(item.alias, column.name)]
    if not aliases:
        return True, None
    sources = [core.columns(entry) for entry in core.entries(select) or []]
    if any(_has_in_any_case(column.name, _known(names or [])) for names in sources):
        return True, None
    if any(names is None or None in names for names in sources):
        # a column whose name isn't known may be it
        return False, None
    if len(aliases) > 1:
        return False, None
    selected = aliases[0].this
    while isinstance(selected, exp.Paren):
        selected = selected.this
    if isinstance(selected, exp.Collate):
        # Snowflake doesn't take GROUP BY of an alias of id COLLATE '' as grouping id, as DuckDB does
        return False, None
    return True, selected


def _ungrouped(item: Expr | str | None) -> Expr | None:
    """A GROUP BY item without the parentheses and empty COLLATE that DuckDB looks through."""
    while isinstance(item, exp.Paren) or (
        isinstance(item, exp.Collate) and isinstance(item.expression, exp.Literal) and item.expression.name == ""
    ):
        item = item.this
    return item if isinstance(item, Expr) else None


def _projection(select: exp.Select, core: _Core) -> list[Expr | str | None]:
    """A core SELECT's select list with its stars expanded into the column names they select, so that an
    ordinal can be resolved. Everything from a star that can't be expanded is None."""
    entries = core.entries(select) or []
    projection: list[Expr | str | None] = []
    for item in select.expressions:
        if _star(item) is None:
            projection.append(item)
        elif (expanded := core.star_names(item, entries)) is not None:
            projection += expanded
        else:
            # the positions of whatever follows aren't known
            return projection + [None] * len(select.expressions)
    return projection


def _known(names: Names) -> list[str]:
    return [name for name in names if name is not None]


def _alike(left: str, right: str) -> bool:
    return fold_case(left) == fold_case(right)


def _has_in_any_case(name: str, names: Iterable[str]) -> bool:
    return fold_case(name) in {fold_case(n) for n in names}


def _count_in_any_case(name: str, names: Iterable[str]) -> int:
    return len({n for n in names if fold_case(n) == fold_case(name)})


def _select_aliases(column: Expr, select: exp.Select) -> list[str]:
    """The aliases a column can name, as often as they're given: in the select list, only those of earlier
    items."""
    item: Expr = column
    while item.parent is not None and item.parent is not select:
        item = item.parent
    items = select.expressions[: item.index] if item.arg_key == "expressions" and item.index is not None else None
    return [e.alias for e in (select.expressions if items is None else items) if isinstance(e, exp.Alias)]


def _plain(node: Expr, modelled: frozenset[str]) -> bool:
    return all(key in modelled for key, value in node.args.items() if value)


def _list(names: Sequence[str] | None) -> Names | None:
    return None if names is None else list(names)


def equal(left: exp.Identifier, right: exp.Identifier) -> bool:
    # as per https://docs.snowflake.com/en/sql-reference/identifiers-syntax#label-identifier-casing
    lid = left.this if left.quoted else left.this.upper()
    rid = right.this if right.quoted else right.this.upper()

    return lid == rid
