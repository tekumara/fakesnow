"""Per-connection AST binder and table metadata coordinator for permanent and temporary tables."""

from __future__ import annotations

import re
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import NoReturn

import snowflake.connector.errors
import sqlglot
from duckdb import DuckDBPyConnection
from sqlglot import Expr, exp
from sqlglot.optimizer.scope import Scope, traverse_scope

from fakesnow.catalog_store import (
    TEMP_CATALOG,
    TEMP_INFO_COLUMNS_VIEW,
    TEMP_INFO_LOAD_HISTORY_VIEW,
    TEMP_INFO_TABLES_VIEW,
    TEMP_SCHEMA,
    TEMP_TABLE_PREFIX,
    LoadHistoryRecord,
    LogicalName,
    PermanentTable,
    RelationKind,
    ResolvedTable,
    TableMetadataStore,
    TempTable,
)
from fakesnow.expr import fold_case
from fakesnow.transforms.transforms import SUCCESS_NOP, describe_table, describe_table_sql

__all__ = [
    "BoundStatement",
    "LoadHistoryRecord",
    "LogicalName",
    "PermanentTable",
    "ResolvedTable",
    "SessionCatalog",
    "TempTable",
]


@dataclass(frozen=True)
class BoundStatement:
    """Result of binding a normalized statement against the session catalog."""

    expression: Expr
    target: ResolvedTable | None
    _commit: Callable[[bool], None]

    def commit(self, *, in_transaction: bool) -> None:
        self._commit(in_transaction)


@dataclass(frozen=True)
class _PendingCreateTable:
    target: ResolvedTable
    replaced_temp: TempTable | None = None
    like_source: ResolvedTable | None = None


@dataclass(frozen=True)
class _PendingRenamePerm:
    old: PermanentTable
    new: PermanentTable


@dataclass(frozen=True)
class _PendingTableComment:
    target: ResolvedTable
    comment: str
    touch_last_altered: bool = False


@dataclass(frozen=True)
class _PendingTextLengths:
    target: ResolvedTable
    lengths: list[tuple[str, int]]


@dataclass
class _PendingEffects:
    create_table: _PendingCreateTable | None = None
    drops: list[ResolvedTable] = field(default_factory=list)
    rename_temp: TempTable | None = None
    rename_perm: _PendingRenamePerm | None = None
    altered_temp: TempTable | None = None
    table_comment: _PendingTableComment | None = None
    text_lengths: _PendingTextLengths | None = None


class SessionCatalog:
    """Unified per-connection binder and table metadata owner for permanent and temporary tables.

    Snowflake scopes temporary tables to (session, database, schema, table) and resolves
    unqualified query/DML/DESCRIBE names along SEARCH_PATH ($current, $public), checking
    temporary before permanent within each schema, while unqualified DDL (CREATE, ALTER,
    DROP, TRUNCATE, COMMENT ON TABLE) targets only $current.

    DuckDB stores session temporary tables in a single flat temp.main namespace and does
    not persist Snowflake-only metadata (VARCHAR(N) lengths or load history). SessionCatalog
    owns statement binding and delegates post-execution metadata writes to TableMetadataStore:
      - Table comments: DuckDB native COMMENT ON TABLE for both permanent and temporary tables.
      - Temporary tables: temp.main overlay tables/views keyed by temp_id, cleaned up
        automatically when the connection closes.
      - Permanent tables: _fs_global._fs_information_schema._fs_columns_ext and per-database
        _fs_information_schema._fs_load_history.
    """

    def __init__(self, duck_conn: DuckDBPyConnection) -> None:
        self._store = TableMetadataStore(duck_conn)

    def resolve_qualified(self, database: str, schema: str, table: str) -> TempTable | None:
        """Resolve an explicit (database, schema, table) against live session temp tables."""
        return self._store.resolve_qualified_temp(database, schema, table)

    def check_reference_case(
        self,
        table: exp.Table,
        current_database: str | None,
        current_schema: str | None,
        *,
        kind: str = "Object",
        qualified: bool = False,
        copy_target: bool = False,
        allow_public_fallback: bool = True,
    ) -> None:
        """Refuse a table a statement reads or writes that only matches a relation under another case.

        Snowflake looks up an unquoted name upper-cased and a quoted one exactly, so `foo` and `"foo"` name
        different relations, where DuckDB matches a permanent relation regardless of case. A name that
        resolves to a temporary relation has already matched exactly. `kind` is how Snowflake names the
        missing relation, eg: "Table" for an INSERT target, `qualified` whether it names it with its
        database and schema, and `copy_target` whether it's a COPY INTO target, which has its own error.
        Without `allow_public_fallback`, an unqualified name is looked up without SEARCH_PATH's fallback
        to PUBLIC, see https://docs.snowflake.com/en/sql-reference/name-resolution
        """
        live = self._store.live_temp_tables()
        resolved = self._resolve_table(
            table, current_database, current_schema, live, allow_public_fallback=allow_public_fallback
        )
        if not isinstance(resolved, PermanentTable):
            return
        database, schema, name = resolved.logical_name
        if fold_case(schema) == "_FS_INFORMATION_SCHEMA":
            # fakesnow's own views, named in lower case, stand in for Snowflake's upper case ones
            return
        if fold_case(schema) == "INFORMATION_SCHEMA":
            # Snowflake's INFORMATION_SCHEMA and its views are named in upper case: fakesnow stands in for
            # them, so only one named in another case reaches here
            schema_exists = schema == "INFORMATION_SCHEMA"
            self._raise_not_found(
                table, database, schema, kind, schema_exists=schema_exists, qualified=qualified, copy_target=copy_target
            )

        # where the name was looked up: an unqualified one along SEARCH_PATH, falling back to PUBLIC
        locations = [(database, schema)]
        if allow_public_fallback and not (table.args.get("catalog") or table.args.get("db")) and schema != "PUBLIC":
            locations.append((database, "PUBLIC"))
        found: list[LogicalName] = []
        for location in locations:
            folded = (fold_case(location[0]), fold_case(location[1]), fold_case(name))
            found += [logical for logical in live if tuple(fold_case(part) for part in logical) == folded]
            found += self._store.permanent_relations_ignoring_case(*location, name)
            if resolved.logical_name in found:
                return
        if not found:
            return

        self._raise_not_found(
            table,
            database,
            schema,
            kind,
            schema_exists=self._store.schema_exists(database, schema),
            qualified=qualified,
            copy_target=copy_target,
        )

    def _raise_not_found(
        self,
        table: exp.Table,
        database: str,
        schema: str,
        kind: str,
        *,
        schema_exists: bool,
        qualified: bool = False,
        copy_target: bool = False,
    ) -> NoReturn:
        def name_sql(part: Expr | None, name: str) -> str:
            # a name written in the statement keeps its quoting, a current one is quoted unless upper case
            if not isinstance(part, exp.Identifier):
                part = exp.Identifier(this=name, quoted=not re.fullmatch(r"[A-Z_][A-Z0-9_$]*", name))
            return part.sql(dialect="snowflake")

        written = ".".join(part.sql(dialect="snowflake") for part in table.parts)
        if copy_target:
            # COPY INTO names its target as written, whichever part of it doesn't exist
            raise snowflake.connector.errors.ProgrammingError(
                msg=f"SQL compilation error:\nTable '{written}' does not exist", errno=1757, sqlstate="42601"
            )

        # like Snowflake, name the first part of the path that doesn't exist under its exact name
        database_sql = name_sql(table.args.get("catalog"), database)
        schema_sql = f"{database_sql}.{name_sql(table.args.get('db'), schema)}"
        if not self._store.database_exists(database):
            kind, missing, sqlstate = "Database", database_sql, "02000"
        elif not schema_exists:
            kind, missing, sqlstate = "Schema", schema_sql, "02000"
        elif qualified:
            missing, sqlstate = f"{schema_sql}.{name_sql(table.this, table.name)}", "42S02"
        else:
            missing, sqlstate = written, "42S02"
            if table.db and not table.catalog:
                # Snowflake fills in the current database of a schema qualified name
                missing = f"{database_sql}.{missing}"
        raise snowflake.connector.errors.ProgrammingError(
            msg=f"SQL compilation error:\n{kind} '{missing}' does not exist or not authorized.",
            errno=2003,
            sqlstate=sqlstate,
        )

    def relation_exists_in_any_case(
        self, table: exp.Table, current_database: str | None, current_schema: str | None
    ) -> bool:
        """Whether DuckDB, matching names regardless of case, could read a relation for an unqualified `table`:
        a temporary or permanent one named like it in any case in a schema on SEARCH_PATH."""
        if not current_database:
            return False
        schemas = self._search_path(current_schema)
        names = {(fold_case(current_database), fold_case(schema), fold_case(table.name)) for schema in schemas}
        return any(tuple(map(fold_case, logical)) in names for logical in self._store.live_temp_tables()) or any(
            self._store.permanent_relations_ignoring_case(current_database, schema, table.name) for schema in schemas
        )

    def write_target_sql(self, table: exp.Table, current_database: str | None, current_schema: str | None) -> str:
        """DuckDB SQL naming the relation a statement writing `table` reaches, eg: a temporary table that shadows
        a permanent one, without SEARCH_PATH's fallback to PUBLIC."""
        resolved = self._resolve_table(
            table, current_database, current_schema, self._store.live_temp_tables(), allow_public_fallback=False
        )
        target = table.copy()
        if resolved is not None:
            _rewrite_table_ref(target, resolved)
            if not isinstance(resolved, TempTable):
                _qualify_table(target, resolved.database, resolved.schema, resolved.table)
        return target.sql(dialect="duckdb")

    def write_schema_exists(self, table: exp.Table, current_database: str | None, current_schema: str | None) -> bool:
        """Whether the schema write_pandas loads `table` into is named exactly, see check_write_location."""
        database, schema = _write_location(table, current_database, current_schema)
        return database is not None and schema is not None and self._store.schema_exists(database, schema)

    def check_write_location(
        self,
        table: exp.Table,
        current_database: str | None,
        current_schema: str | None,
        *,
        creates: bool,
        replaces: bool = False,
        appends: bool = False,
    ) -> None:
        """Refuse a table write_pandas loads whose database or schema isn't named exactly, eg: in another case, as
        Snowflake fails to find it, before anything is created, dropped or truncated; where it only
        `appends`, with COPY INTO's error, which a table that doesn't exist gets too. Where it `creates` the table,
        refuse one that exists only in another case, which Snowflake creates beside it, but DuckDB can't; where it
        `replaces` it, ie: drops it first, even behind a temporary table, which the drop removes."""
        database, schema = _write_location(table, current_database, current_schema)
        if database is None or schema is None:
            return
        if not self._store.schema_exists(database, schema):
            self._raise_not_found(table, database, schema, "Table", schema_exists=False, copy_target=appends)
        if appends:
            resolved = self._resolve_table(
                table, current_database, current_schema, self._store.live_temp_tables(), allow_public_fallback=False
            )
            if isinstance(resolved, PermanentTable) and not self._store.permanent_relation_exists(
                *resolved.logical_name
            ):
                self._raise_not_found(table, database, schema, "Table", schema_exists=True, copy_target=True)
        if not creates:
            return
        live_by_name = {} if replaces else self._store.live_temp_tables()
        resolved = self._resolve_table(
            table, current_database, current_schema, live_by_name, allow_public_fallback=False
        )
        if (
            isinstance(resolved, PermanentTable)
            and not self._store.permanent_relation_exists(*resolved.logical_name)
            and self._store.permanent_relations_ignoring_case(*resolved.logical_name)
        ):
            raise NotImplementedError(f"creating table {table.sql(dialect='snowflake')} beside one in another case")

    def permanent_relation_exists(
        self, table: exp.Table, current_database: str | None, current_schema: str | None
    ) -> bool:
        """Whether a permanent relation is named exactly `table`, which CREATE TABLE IF NOT EXISTS leaves as it is."""
        logical_name = _extract_logical_name(table, current_database, current_schema)
        return logical_name is not None and self._store.permanent_relation_exists(*logical_name)

    def relation_exists(self, table: exp.Table, current_database: str | None, current_schema: str | None) -> bool:
        """Whether a query reading `table` finds a relation under its exact name."""
        resolved = self._resolve_table(table, current_database, current_schema, self._store.live_temp_tables())
        if isinstance(resolved, PermanentTable):
            return self._store.permanent_relation_exists(*resolved.logical_name)
        return resolved is not None

    def column_names(
        self, table: exp.Table, current_database: str | None, current_schema: str | None
    ) -> list[str] | None:
        """The column names, exactly as stored, of the relation a query would read for `table`.

        None when that relation doesn't exist under its exact name, or is one of fakesnow's own views.
        """
        resolved = self._resolve_table(table, current_database, current_schema, self._store.live_temp_tables())
        if resolved is None or fold_case(resolved.schema) == "_FS_INFORMATION_SCHEMA":
            return None
        return self._store.column_names(resolved) or None

    def has_loaded_file(self, target: ResolvedTable, file_name: str) -> bool:
        """Return whether file_name was previously loaded into this table instance."""
        return self._store.has_loaded_file(target, file_name)

    def record_load_history(self, target: ResolvedTable, records: Sequence[LoadHistoryRecord]) -> None:
        """Persist COPY INTO load-history rows for either a temporary or permanent table."""
        self._store.record_load_history(target, records)

    def _search_path(self, current_schema: str | None) -> list[str]:
        schemas: list[str] = []
        if current_schema:
            schemas.append(current_schema)
        if "PUBLIC" not in schemas:
            schemas.append("PUBLIC")
        return schemas

    def _resolve_table(
        self,
        table: exp.Table,
        current_database: str | None,
        current_schema: str | None,
        live_by_name: dict[LogicalName, TempTable],
        *,
        allow_public_fallback: bool = True,
    ) -> ResolvedTable | None:
        """Resolve a table reference to a live TempTable or PermanentTable (marking PUBLIC fallbacks)."""
        name = _ident_name(table.this)
        if not name:
            return None

        catalog = _ident_name(table.args.get("catalog"))
        db = _ident_name(table.args.get("db"))

        if catalog or db:
            resolved_db = catalog or current_database
            resolved_schema = db or current_schema
            if not (resolved_db and resolved_schema):
                return None
            if temp := live_by_name.get((resolved_db, resolved_schema, name)):
                return temp
            return PermanentTable(resolved_db, resolved_schema, name)

        if not current_database:
            return None

        candidates = (
            self._search_path(current_schema) if allow_public_fallback else ([current_schema] if current_schema else [])
        )
        for idx, cand_schema in enumerate(candidates):
            if temp := live_by_name.get((current_database, cand_schema, name)):
                return temp
            # Check permanent relation before continuing to the next schema in SEARCH_PATH,
            # because a permanent object in $current shadows a temp or permanent object in $public.
            if idx == 0 and len(candidates) > 1:
                if self._store.permanent_relation_exists(current_database, cand_schema, name):
                    return PermanentTable(current_database, cand_schema, name)
            elif idx > 0 and self._store.permanent_relation_exists(current_database, cand_schema, name):
                return PermanentTable(current_database, cand_schema, name, from_public_fallback=True)

        if current_schema:
            return PermanentTable(current_database, current_schema, name)
        return None

    def prepare(
        self,
        expression: Expr,
        current_database: str | None,
        current_schema: str | None,
    ) -> BoundStatement:
        """Bind a normalized Snowflake AST and capture pending metadata effects."""
        effects = _PendingEffects()
        resolved_target: ResolvedTable | None = None
        bound_expr = expression

        def make_bound(expr_out: Expr, target: ResolvedTable | None) -> BoundStatement:
            return BoundStatement(
                expression=expr_out,
                target=target,
                _commit=lambda in_tx: self._apply_effects(effects, in_transaction=in_tx),
            )

        live = self._store.live_temp_tables()
        skip_ids: set[int] = set()

        # 1. Statement targets (must be classified distinctly from query sources).
        if isinstance(expression, exp.Create) and not expression.args.get("merge_internal"):
            create_kind = str(expression.args.get("kind") or "").upper()
            is_temporary = bool(expression.find(exp.TemporaryProperty))
            if create_kind == "TABLE" or (create_kind == "VIEW" and is_temporary):
                # A temporary view is named like a temporary table: DuckDB keeps both in its temp catalog.
                resolved_target = self._prepare_create_table(
                    expression,
                    current_database,
                    current_schema,
                    live,
                    effects,
                    skip_ids,
                    is_temporary=is_temporary,
                    kind="VIEW" if create_kind == "VIEW" else "TABLE",
                )
            elif create_kind == "VIEW":
                self._prepare_create_view(expression, skip_ids)
        elif isinstance(expression, exp.Comment) and str(expression.args.get("kind") or "").upper() == "TABLE":
            replaced_expr, resolved_target = self._prepare_comment_on_table(
                expression, current_database, current_schema, live, effects
            )
            if replaced_expr is not None:
                return make_bound(replaced_expr, resolved_target)
        elif isinstance(expression, exp.Drop) and (drop_kind := str(expression.args.get("kind") or "").upper()) in (
            "TABLE",
            "VIEW",
        ):
            resolved_target = self._prepare_drop(
                expression,
                "VIEW" if drop_kind == "VIEW" else "TABLE",
                current_database,
                current_schema,
                live,
                effects,
                skip_ids,
            )
        elif isinstance(expression, exp.Alter) and str(expression.args.get("kind") or "").upper() == "TABLE":
            replaced_expr, resolved_target = self._prepare_alter(
                expression, current_database, current_schema, live, effects, skip_ids
            )
            if replaced_expr is not None:
                return make_bound(replaced_expr, resolved_target)
        elif isinstance(expression, exp.TruncateTable):
            self._prepare_truncate(expression, current_database, current_schema, live, skip_ids)
        elif isinstance(expression, exp.Describe) and str(expression.args.get("kind") or "").upper() in (
            "TABLE",
            "VIEW",
        ):
            resolved_target = self._prepare_describe(expression, current_database, current_schema, live, skip_ids)
        elif isinstance(expression, exp.Copy):
            resolved_target = self._prepare_copy(expression, current_database, current_schema, live, skip_ids)
        elif isinstance(expression, exp.Insert):
            self._prepare_dml_target(expression, current_database, current_schema, live, skip_ids, allow_alias=False)
        elif isinstance(expression, (exp.Update, exp.Delete)):
            self._prepare_dml_target(expression, current_database, current_schema, live, skip_ids, allow_alias=True)

        # 2. Query sources, subqueries, JOINs, LIKE/USING sources, and INFORMATION_SCHEMA overlays.
        if self._store.initialized or (current_database and current_schema and current_schema != "PUBLIC"):
            self._rewrite_references(bound_expr, current_database, current_schema, live, skip_ids)
        return make_bound(bound_expr, resolved_target)

    def describe_sql(
        self,
        bound: BoundStatement,
        current_database: str | None,
        current_schema: str | None,
    ) -> str:
        """Build the Snowflake-compatible DESCRIBE TABLE/VIEW SQL for a bound statement."""
        if isinstance(bound.target, TempTable):
            t = bound.target
            return describe_table_sql(
                t.database,
                t.schema,
                t.table,
                source=f"{TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_INFO_COLUMNS_VIEW}",
            )
        return bound.expression.transform(lambda e: describe_table(e, current_database, current_schema)).sql(
            dialect="duckdb"
        )

    def _prepare_create_table(
        self,
        expression: exp.Create,
        current_database: str | None,
        current_schema: str | None,
        live: dict[LogicalName, TempTable],
        effects: _PendingEffects,
        skip_ids: set[int],
        *,
        is_temporary: bool,
        kind: RelationKind = "TABLE",
    ) -> ResolvedTable | None:
        target = _extract_target_table(expression.this)
        if target is None:
            return None
        skip_ids.add(id(target))

        # Always strip Snowflake's COMMENT = ... property before DuckDB sees the statement.
        comment = _pop_create_comment(expression)
        text_lengths = _extract_text_lengths(expression)

        logical_name = _extract_logical_name(target, current_database, current_schema)
        if logical_name is None:
            return None
        db, schema, table_name = logical_name

        if_not_exists = bool(expression.args.get("exists"))
        replaced_temp: TempTable | None = None

        if is_temporary:
            schema_oid = self._store.schema_oid(db, schema)
            if schema_oid is None:
                raise snowflake.connector.errors.ProgrammingError(
                    msg=f"SQL compilation error:\nSchema '{db}.{schema}' does not exist or not authorized.",
                    errno=2003,
                    sqlstate="42S02",
                )

            # DuckDB rejects foreign-key constraints on temp tables referencing permanent tables;
            # Snowflake parses FK syntax without enforcing it.
            _strip_foreign_key_constraints(expression)

            existing = live.get(logical_name)
            replace = bool(expression.args.get("replace"))
            if existing is not None:
                if existing.kind != kind:
                    raise snowflake.connector.errors.ProgrammingError(
                        msg=f"SQL compilation error:\nObject '{table_name}' already exists as {existing.kind}",
                        errno=1998,
                        sqlstate="42710",
                    )
                if if_not_exists:
                    # Let DuckDB treat CREATE TEMPORARY TABLE IF NOT EXISTS <existing> as a no-op.
                    _set_temp_target(target, existing.physical_name)
                    return existing
                if not replace:
                    raise snowflake.connector.errors.ProgrammingError(
                        msg=f"SQL compilation error:\nObject '{table_name}' already exists.",
                        errno=2002,
                        sqlstate="42710",
                    )

            temp_id = uuid.uuid4().hex[:16]
            physical_name = f"{TEMP_TABLE_PREFIX}{temp_id}"
            _set_temp_target(target, physical_name)
            # Creating under a fresh unique physical name makes self-referential
            # CREATE OR REPLACE TEMP TABLE t AS SELECT * FROM t atomic.
            expression.set("replace", False)

            resolved: ResolvedTable = TempTable(
                database=db,
                schema=schema,
                table=table_name,
                temp_id=temp_id,
                physical_name=physical_name,
                owner_schema_oid=schema_oid,
                kind=kind,
            )
            replaced_temp = existing
        else:
            resolved = PermanentTable(database=db, schema=schema, table=table_name)
            if if_not_exists and self._store.permanent_relation_exists(db, schema, table_name):
                # DuckDB treats CREATE TABLE IF NOT EXISTS <existing> as a no-op; preserve existing metadata.
                return resolved

        # Capture LIKE source before rewriting references so we can propagate VARCHAR(N) lengths.
        like_source = (
            self._resolve_table(like_prop.this, current_database, current_schema, live)
            if (like_prop := expression.find(exp.LikeProperty)) and isinstance(like_prop.this, exp.Table)
            else None
        )

        effects.create_table = _PendingCreateTable(
            target=resolved,
            replaced_temp=replaced_temp,
            like_source=like_source,
        )
        if comment is not None:
            effects.table_comment = _PendingTableComment(target=resolved, comment=comment)
        if text_lengths:
            effects.text_lengths = _PendingTextLengths(target=resolved, lengths=text_lengths)
        return resolved

    def _prepare_create_view(self, expression: exp.Create, skip_ids: set[int]) -> None:
        _pop_create_comment(expression)
        if target := _extract_target_table(expression.this):
            skip_ids.add(id(target))

    def _prepare_comment_on_table(
        self,
        expression: exp.Comment,
        current_database: str | None,
        current_schema: str | None,
        live: dict[LogicalName, TempTable],
        effects: _PendingEffects,
    ) -> tuple[Expr | None, ResolvedTable | None]:
        target = expression.this
        comment_expr = expression.args.get("expression")
        if not isinstance(target, exp.Table) or not isinstance(comment_expr, (exp.Literal, exp.RawString, exp.Var)):
            return None, None

        return self._prepare_table_comment(
            target,
            comment_expr.this,
            if_exists=bool(expression.args.get("exists")),
            current_database=current_database,
            current_schema=current_schema,
            live=live,
            effects=effects,
        )

    def _prepare_table_comment(
        self,
        target: exp.Table,
        comment: str,
        *,
        if_exists: bool,
        current_database: str | None,
        current_schema: str | None,
        live: dict[LogicalName, TempTable],
        effects: _PendingEffects,
    ) -> tuple[Expr | None, ResolvedTable | None]:
        # DDL operates only in $current when unqualified (never falls back to $public).
        resolved = self._resolve_table(target, current_database, current_schema, live, allow_public_fallback=False)
        if resolved is None:
            return None, None

        if isinstance(resolved, PermanentTable) and not self._store.permanent_relation_exists(
            resolved.database, resolved.schema, resolved.table
        ):
            if if_exists:
                return SUCCESS_NOP.copy(), None
            raise snowflake.connector.errors.ProgrammingError(
                msg=(
                    "SQL compilation error:\n"
                    f"Table '{resolved.database}.{resolved.schema}.{resolved.table}' does not exist or not authorized."
                ),
                errno=2003,
                sqlstate="42S02",
            )

        effects.table_comment = _PendingTableComment(
            target=resolved,
            comment=comment,
            touch_last_altered=isinstance(resolved, TempTable),
        )
        return SUCCESS_NOP.copy(), resolved

    def _prepare_drop(
        self,
        expression: exp.Drop,
        drop_kind: RelationKind,
        current_database: str | None,
        current_schema: str | None,
        live: dict[LogicalName, TempTable],
        effects: _PendingEffects,
        skip_ids: set[int],
    ) -> ResolvedTable | None:
        tables: list[exp.Table] = []
        if isinstance(expression.this, exp.Table):
            tables.append(expression.this)
        for tbl in expression.args.get("tables") or []:
            if isinstance(tbl, exp.Table) and tbl not in tables:
                tables.append(tbl)

        first_target: ResolvedTable | None = None
        for table in tables:
            skip_ids.add(id(table))
            resolved = self._resolve_table(table, current_database, current_schema, live, allow_public_fallback=False)
            if resolved is None:
                continue
            if isinstance(resolved, TempTable):
                if resolved.kind != drop_kind:
                    raise snowflake.connector.errors.ProgrammingError(
                        msg=(
                            "SQL compilation error: "
                            f"Object found is of type '{resolved.kind}', not specified type '{drop_kind}'."
                        ),
                        errno=2203,
                        sqlstate="02000",
                    )
                _rewrite_to_temp(table, resolved.physical_name, alias=None)
            elif drop_kind == "VIEW":
                # a permanent view is dropped by DuckDB as it is, and a table of that name is not touched
                continue
            effects.drops.append(resolved)
            if first_target is None:
                first_target = resolved
        return first_target

    def _prepare_alter(
        self,
        expression: exp.Alter,
        current_database: str | None,
        current_schema: str | None,
        live: dict[LogicalName, TempTable],
        effects: _PendingEffects,
        skip_ids: set[int],
    ) -> tuple[Expr | None, ResolvedTable | None]:
        """Prepare ALTER TABLE, returning (replacement_expr, target) for catalog-only operations."""
        target = expression.this
        if not isinstance(target, exp.Table):
            return None, None
        skip_ids.add(id(target))

        if (
            (sexp := expression.find(exp.AlterSet))
            and (scp := sexp.find(exp.SchemaCommentProperty))
            and isinstance(scp.this, (exp.Literal, exp.RawString, exp.Var))
        ):
            return self._prepare_table_comment(
                target,
                scp.this.this,
                if_exists=bool(expression.args.get("exists")),
                current_database=current_database,
                current_schema=current_schema,
                live=live,
                effects=effects,
            )

        resolved = self._resolve_table(target, current_database, current_schema, live, allow_public_fallback=False)
        if resolved is None:
            return None, None

        actions = expression.args.get("actions") or []
        if isinstance(resolved, PermanentTable):
            if (
                len(actions) == 1
                and isinstance(actions[0], exp.AlterRename)
                and isinstance(actions[0].this, exp.Table)
                and (new_name := _ident_name(actions[0].this.this))
            ):
                # DuckDB's ALTER TABLE RENAME keeps permanent tables in the same database and schema.
                new_target = PermanentTable(resolved.database, resolved.schema, new_name)
                if new_target.logical_name != resolved.logical_name:
                    effects.rename_perm = _PendingRenamePerm(old=resolved, new=new_target)
                return None, new_target

            if text_lengths := _extract_text_lengths(expression):
                effects.text_lengths = _PendingTextLengths(target=resolved, lengths=text_lengths)
            return None, resolved

        if len(actions) == 1 and isinstance(actions[0], exp.AlterRename) and isinstance(actions[0].this, exp.Table):
            new_tbl = actions[0].this
            new_name = _ident_name(new_tbl.this)
            if not new_name:
                return None, resolved
            new_db = _ident_name(new_tbl.args.get("catalog")) or resolved.database
            new_schema = _ident_name(new_tbl.args.get("db")) or resolved.schema
            new_schema_oid = self._store.schema_oid(new_db, new_schema)
            if new_schema_oid is None:
                raise snowflake.connector.errors.ProgrammingError(
                    msg=f"SQL compilation error:\nSchema '{new_db}.{new_schema}' does not exist or not authorized.",
                    errno=2003,
                    sqlstate="42S02",
                )
            conflict = live.get((new_db, new_schema, new_name))
            if conflict is not None and conflict.temp_id != resolved.temp_id:
                raise snowflake.connector.errors.ProgrammingError(
                    msg=f"SQL compilation error:\nObject '{new_name}' already exists.",
                    errno=2002,
                    sqlstate="42710",
                )
            renamed = TempTable(
                database=new_db,
                schema=new_schema,
                table=new_name,
                temp_id=resolved.temp_id,
                physical_name=resolved.physical_name,
                owner_schema_oid=new_schema_oid,
                kind=resolved.kind,
            )
            effects.rename_temp = renamed
            return SUCCESS_NOP.copy(), renamed

        _rewrite_to_temp(target, resolved.physical_name, alias=None)
        effects.altered_temp = resolved
        if text_lengths := _extract_text_lengths(expression):
            effects.text_lengths = _PendingTextLengths(target=resolved, lengths=text_lengths)
        return None, resolved

    def _prepare_truncate(
        self,
        expression: exp.TruncateTable,
        current_database: str | None,
        current_schema: str | None,
        live: dict[LogicalName, TempTable],
        skip_ids: set[int],
    ) -> None:
        targets: list[exp.Table] = []
        if isinstance(expression.this, exp.Table):
            targets.append(expression.this)
        for tbl in expression.expressions:
            if isinstance(tbl, exp.Table) and tbl not in targets:
                targets.append(tbl)
        for table in targets:
            skip_ids.add(id(table))
            resolved = self._resolve_table(table, current_database, current_schema, live, allow_public_fallback=False)
            if isinstance(resolved, TempTable):
                _rewrite_to_temp(table, resolved.physical_name, alias=None)

    def _prepare_describe(
        self,
        expression: exp.Describe,
        current_database: str | None,
        current_schema: str | None,
        live: dict[LogicalName, TempTable],
        skip_ids: set[int],
    ) -> ResolvedTable | None:
        table = expression.find(exp.Table)
        if table is None:
            return None
        skip_ids.add(id(table))
        if _ident_name(table.args.get("db")) == "_FS_INFORMATION_SCHEMA":
            return None

        resolved = self._resolve_table(table, current_database, current_schema, live)
        if resolved is not None:
            _rewrite_table_ref(table, resolved)
        return resolved

    def _prepare_copy(
        self,
        expression: exp.Copy,
        current_database: str | None,
        current_schema: str | None,
        live: dict[LogicalName, TempTable],
        skip_ids: set[int],
    ) -> ResolvedTable | None:
        target = _extract_target_table(expression.this)
        if target is None:
            return None
        skip_ids.add(id(target))

        resolved = self._resolve_table(target, current_database, current_schema, live)
        if resolved is not None:
            _rewrite_table_ref(target, resolved)
        return resolved

    def _prepare_dml_target(
        self,
        expression: exp.Insert | exp.Update | exp.Delete,
        current_database: str | None,
        current_schema: str | None,
        live: dict[LogicalName, TempTable],
        skip_ids: set[int],
        *,
        allow_alias: bool,
    ) -> None:
        target = _extract_target_table(expression.this)
        if target is None:
            return
        skip_ids.add(id(target))

        resolved = self._resolve_table(target, current_database, current_schema, live)
        if resolved is not None:
            _rewrite_table_ref(target, resolved, expression, allow_alias=allow_alias)

    def _rewrite_references(
        self,
        expression: Expr,
        current_database: str | None,
        current_schema: str | None,
        live: dict[LogicalName, TempTable],
        skip_ids: set[int],
    ) -> None:
        is_merge_internal = bool(expression.args.get("merge_internal"))

        # 1. Scope-based query sources (SELECT, JOIN, subqueries, CTE bodies).
        for scope in traverse_scope(expression):
            self._rewrite_scope_sources(
                scope, expression, current_database, current_schema, live, skip_ids, is_merge_internal
            )

        # 2. Non-SELECT table sources not exposed by traverse_scope (DELETE USING, LIKE, CLONE).
        for table in list(expression.find_all(exp.Table)):
            if id(table) in skip_ids or not isinstance(table.this, exp.Identifier):
                continue
            if is_merge_internal and _ident_name(table.this) == "MERGE_CANDIDATES":
                continue
            parent = table.parent
            if isinstance(parent, (exp.Clone, exp.LikeProperty)):
                skip_ids.add(id(table))
                if resolved := self._resolve_table(table, current_database, current_schema, live):
                    _rewrite_table_ref(table, resolved)
            elif isinstance(parent, (exp.Delete, exp.Merge)) and table.arg_key == "using":
                skip_ids.add(id(table))
                if resolved := self._resolve_table(table, current_database, current_schema, live):
                    _rewrite_table_ref(table, resolved, parent, allow_alias=True)

    def _rewrite_scope_sources(
        self,
        scope: Scope,
        statement: Expr,
        current_database: str | None,
        current_schema: str | None,
        live: dict[LogicalName, TempTable],
        skip_ids: set[int],
        is_merge_internal: bool,
    ) -> None:
        tables = [
            source
            for source in scope.sources.values()
            if isinstance(source, exp.Table)
            and id(source) not in skip_ids
            and isinstance(source.this, exp.Identifier)
            and not (is_merge_internal and _ident_name(source.this) == "MERGE_CANDIDATES")
        ]
        if not tables:
            return

        # For UPDATE ... FROM and DELETE ... USING, SQLGlot wraps the FROM/USING table in a
        # scope whose expression is the Table itself; walk the enclosing statement to reach
        # SET/WHERE column qualifiers.
        col_root = scope.expression if isinstance(scope.expression, exp.Select) else statement

        for table in tables:
            skip_ids.add(id(table))
            if self._store.initialized and _is_info_schema_overlay_target(table):
                self._overlay_info_schema_table(table, current_database)
                continue

            if resolved := self._resolve_table(table, current_database, current_schema, live):
                # Hygienic implicit alias preservation: keeps unqualified t.col valid in DuckDB
                # and matches Snowflake's duplicate-alias rejection for unaliased same-name joins.
                _rewrite_table_ref(table, resolved, col_root, allow_alias=True)

    def _overlay_info_schema_table(self, table: exp.Table, current_database: str | None) -> None:
        name = _ident_name(table.this)
        assert name in {"_FS_TABLES", "_FS_COLUMNS", "_FS_LOAD_HISTORY"}
        catalog = _ident_name(table.args.get("catalog")) or current_database
        if not catalog:
            return

        alias = table.args.get("alias")
        perm_ref = table.copy()
        perm_ref.set("alias", None)
        catalog_lit = exp.Literal.string(catalog).sql(dialect="duckdb")
        if name == "_FS_LOAD_HISTORY":
            union_sql = (
                f"SELECT * FROM {perm_ref.sql(dialect='duckdb')} "
                f"UNION ALL "
                f"SELECT SCHEMA_NAME, FILE_NAME, TABLE_NAME, LAST_LOAD_TIME, STATUS, "
                f"ROW_COUNT, ROW_PARSED, FIRST_ERROR_MESSAGE, FIRST_ERROR_LINE_NUMBER, "
                f"FIRST_ERROR_CHARACTER_POSITION, FIRST_ERROR_COL_NAME, ERROR_COUNT, ERROR_LIMIT "
                f"FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_INFO_LOAD_HISTORY_VIEW} "
                f"WHERE DATABASE_NAME = {catalog_lit}"
            )
        else:
            temp_view = TEMP_INFO_TABLES_VIEW if name == "_FS_TABLES" else TEMP_INFO_COLUMNS_VIEW
            union_sql = (
                f"SELECT * FROM {perm_ref.sql(dialect='duckdb')} "
                f"UNION ALL "
                f"SELECT * FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{temp_view} "
                f"WHERE TABLE_CATALOG = {catalog_lit}"
            )
        subquery = exp.Subquery(
            this=sqlglot.parse_one(union_sql, read="duckdb"),
            alias=alias or exp.TableAlias(this=exp.Identifier(this=name, quoted=False)),
        )
        table.replace(subquery)

    def _apply_effects(self, effects: _PendingEffects, *, in_transaction: bool) -> None:
        """Apply catalog and metadata updates after DuckDB execution succeeds."""
        if effects.create_table is not None:
            pending = effects.create_table
            like_lengths = self._store.read_text_lengths(pending.like_source) if pending.like_source is not None else []
            if isinstance(pending.target, TempTable):
                self._store.register_temp_table(pending.target, replaced=pending.replaced_temp)
            else:
                self._store.reset_permanent_table(pending.target)
            if like_lengths:
                self._store.write_text_lengths(pending.target, like_lengths)

        for dropped in effects.drops:
            if isinstance(dropped, TempTable):
                self._store.remove_temp_table(dropped, drop_physical=False)
            else:
                self._store.delete_permanent_column_ext(dropped)

        if effects.rename_temp is not None:
            self._store.rename_temp_table(effects.rename_temp)

        if effects.rename_perm is not None:
            self._store.rename_permanent_column_ext(effects.rename_perm.old, effects.rename_perm.new)

        if effects.altered_temp is not None:
            self._store.touch_temp_last_altered(effects.altered_temp.temp_id)

        if effects.table_comment is not None:
            self._store.write_table_comment(
                effects.table_comment.target,
                effects.table_comment.comment,
                touch_last_altered=effects.table_comment.touch_last_altered,
            )

        if effects.text_lengths is not None:
            self._store.write_text_lengths(effects.text_lengths.target, effects.text_lengths.lengths)

        if self._store.initialized and not in_transaction:
            self._store.prune_orphaned_temps()


def _ident_name(identifier: Expr | None) -> str | None:
    if not isinstance(identifier, exp.Identifier):
        return None
    return identifier.name if identifier.quoted else identifier.name.upper()


def _write_location(
    table: exp.Table, current_database: str | None, current_schema: str | None
) -> tuple[str | None, str | None]:
    """The database and schema a write to `table` names."""
    return table.catalog or current_database, table.db or current_schema


def _extract_target_table(node: Expr | None) -> exp.Table | None:
    if isinstance(node, exp.Schema):
        node = node.this
    return node if isinstance(node, exp.Table) else None


def _extract_logical_name(
    table: exp.Table,
    current_database: str | None,
    current_schema: str | None,
) -> LogicalName | None:
    name = _ident_name(table.this)
    db = _ident_name(table.args.get("catalog")) or current_database
    schema = _ident_name(table.args.get("db")) or current_schema
    if not (db and schema and name):
        return None
    return (db, schema, name)


def _pop_create_comment(expression: exp.Create) -> str | None:
    """Remove SchemaCommentProperty from CREATE TABLE/VIEW properties and return its string value."""
    props = expression.args.get("properties")
    if not isinstance(props, exp.Properties):
        return None

    comment: str | None = None
    other_props: list[Expr] = []
    for prop in props.expressions:
        if isinstance(prop, exp.SchemaCommentProperty) and isinstance(prop.this, (exp.Literal, exp.RawString, exp.Var)):
            comment = prop.this.this
        else:
            other_props.append(prop)
    if comment is not None:
        props.set("expressions", other_props)
    return comment


def _extract_text_lengths(expression: exp.Create | exp.Alter) -> list[tuple[str, int]]:
    """Extract (column_name, character_maximum_length) pairs for VARCHAR/TEXT columns."""
    if isinstance(expression, exp.Create):
        if isinstance(expression.this, exp.Schema):
            expressions = expression.this.expressions
        elif isinstance(expression.expression, Expr) and (select := expression.expression.find(exp.Select)):
            expressions = select.expressions
        else:
            expressions = []
    else:
        expressions = expression.args.get("actions") or []

    text_types = (exp.DataType.Type.VARCHAR, exp.DataType.Type.TEXT)
    text_lengths: list[tuple[str, int]] = []
    for e in expressions:
        if isinstance(e, exp.ColumnDef):
            dts = [e.kind] if isinstance(e.kind, exp.DataType) and e.kind.this in text_types else []
        elif isinstance(e, exp.AlterColumn):
            dtype = e.args.get("dtype")
            dts = [dtype] if isinstance(dtype, exp.DataType) and dtype.this in text_types else []
        else:
            dts = [dt for dt in e.find_all(exp.DataType) if dt.this in text_types]

        if not dts:
            continue

        col_name = e.alias if isinstance(e, exp.Alias) else e.name
        if not col_name:
            continue

        if (
            len(dts) == 1
            and (dt_size := dts[0].find(exp.DataTypeParam))
            and isinstance(dt_size.this, exp.Literal)
            and isinstance(dt_size.this.this, str)
        ):
            size = int(dt_size.this.this)
        else:
            size = 16777216
        text_lengths.append((col_name, size))

    return text_lengths


def _is_info_schema_overlay_target(table: exp.Table) -> bool:
    return _ident_name(table.args.get("db")) == "_FS_INFORMATION_SCHEMA" and _ident_name(table.this) in {
        "_FS_TABLES",
        "_FS_COLUMNS",
        "_FS_LOAD_HISTORY",
    }


def _set_temp_target(table: exp.Table, physical_name: str) -> None:
    table.set("catalog", None)
    table.set("db", None)
    table.set("this", exp.Identifier(this=physical_name, quoted=False))


def _rewrite_to_temp(table: exp.Table, physical_name: str, *, alias: exp.TableAlias | None) -> None:
    table.set("catalog", exp.Identifier(this=TEMP_CATALOG, quoted=False))
    table.set("db", exp.Identifier(this=TEMP_SCHEMA, quoted=False))
    table.set("this", exp.Identifier(this=physical_name, quoted=False))
    table.set("alias", alias)


def _qualify_table(table: exp.Table, database: str, schema: str, name: str) -> None:
    table.set("catalog", exp.Identifier(this=database, quoted=True))
    table.set("db", exp.Identifier(this=schema, quoted=True))
    table.set("this", exp.Identifier(this=name, quoted=True))


def _rewrite_table_ref(
    table: exp.Table,
    resolved: ResolvedTable,
    col_root: Expr | None = None,
    *,
    allow_alias: bool = False,
) -> None:
    if isinstance(resolved, TempTable):
        orig_catalog = _ident_name(table.args.get("catalog"))
        orig_db = _ident_name(table.args.get("db"))
        alias = table.args.get("alias")
        if allow_alias and alias is None:
            alias = exp.TableAlias(this=exp.Identifier(this=resolved.table, quoted=True))
        _rewrite_to_temp(table, resolved.physical_name, alias=alias if allow_alias else None)
        if allow_alias and col_root is not None:
            bound_alias = _ident_name(alias.this) if isinstance(alias, exp.TableAlias) else resolved.table
            assert bound_alias is not None
            _strip_qualified_column_prefixes(col_root, orig_catalog, orig_db, resolved.table, bound_alias)
    elif resolved.from_public_fallback:
        _qualify_table(table, resolved.database, resolved.schema, resolved.table)


def _strip_foreign_key_constraints(expression: exp.Create) -> None:
    for constraint in list(expression.find_all(exp.ColumnConstraint)):
        if isinstance(constraint.args.get("kind"), exp.Reference):
            constraint.pop()
    for fk in list(expression.find_all(exp.ForeignKey)):
        fk.pop()


def _strip_qualified_column_prefixes(
    root: Expr,
    orig_catalog: str | None,
    orig_db: str | None,
    logical_table: str,
    bound_alias: str,
) -> None:
    """Rewrite 2-/3-part column qualifiers (db.schema.t.col or schema.t.col) to bound_alias.col.

    Single-part qualifiers (t.col) already bind naturally via hygienic AS "<logical>" aliasing;
    only multi-part qualifiers or colliding scope aliases need rewriting.
    """
    for col in root.find_all(exp.Column):
        col_table = _ident_name(col.args.get("table"))
        if col_table != logical_table:
            continue
        col_db = _ident_name(col.args.get("db"))
        col_catalog = _ident_name(col.args.get("catalog"))
        if col_db is None and col_catalog is None:
            if bound_alias != logical_table:
                col.set("table", exp.Identifier(this=bound_alias, quoted=True))
            continue
        if orig_db is not None and col_db != orig_db:
            continue
        if orig_catalog is not None and col_catalog is not None and col_catalog != orig_catalog:
            continue
        col.set("catalog", None)
        col.set("db", None)
        col.set("table", exp.Identifier(this=bound_alias, quoted=True))
