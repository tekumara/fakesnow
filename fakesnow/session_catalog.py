"""Per-connection AST binder and table metadata coordinator for permanent and temporary tables."""

from __future__ import annotations

import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field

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
    ColumnMetadata,
    LoadHistoryRecord,
    LogicalName,
    PermanentTable,
    RelationKind,
    ResolvedTable,
    TableMetadataStore,
    TempTable,
)
from fakesnow.transforms.transforms import SNOWFLAKE_TYPE, SUCCESS_NOP, describe_table, describe_table_sql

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
class _PendingColumnMetadata:
    target: ResolvedTable
    columns: list[ColumnMetadata]
    dropped: list[str] = field(default_factory=list)
    renamed: list[tuple[str, str]] = field(default_factory=list)


@dataclass
class _PendingEffects:
    create_table: _PendingCreateTable | None = None
    drops: list[ResolvedTable] = field(default_factory=list)
    rename_temp: TempTable | None = None
    rename_perm: _PendingRenamePerm | None = None
    altered_temp: TempTable | None = None
    table_comment: _PendingTableComment | None = None
    column_metadata: _PendingColumnMetadata | None = None


class SessionCatalog:
    """Unified per-connection binder and table metadata owner for permanent and temporary tables.

    Snowflake scopes temporary tables to (session, database, schema, table) and resolves
    unqualified query/DML/DESCRIBE names along SEARCH_PATH ($current, $public), checking
    temporary before permanent within each schema, while unqualified DDL (CREATE, ALTER,
    DROP, TRUNCATE, COMMENT ON TABLE) targets only $current.

    DuckDB stores session temporary tables in a single flat temp.main namespace and does
    not persist Snowflake-only metadata (VARCHAR(N) lengths, ARRAY/OBJECT/TIMESTAMP_LTZ types or load history).
    SessionCatalog owns statement binding and delegates post-execution metadata writes to TableMetadataStore:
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

    def column_types(self, tables: Sequence[str]) -> list[tuple[str, str, str, str, str | None]]:
        """Return (database, schema, table, column, declared type) for the named tables a bound statement reads."""
        return self._store.column_types(tables)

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
                self._prepare_create_view(expression, current_database, current_schema, effects, skip_ids)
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
        elif isinstance(expression, exp.Alter) and (
            (alter_kind := str(expression.args.get("kind") or "").upper()) == "TABLE"
            or (alter_kind == "VIEW" and _is_rename(expression))
        ):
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
            # DESCRIBE <query>, eg: from cursor.describe(), reads the query's sources without running it
            described = bound_expr.this if isinstance(bound_expr, exp.Describe) else None
            root = described if isinstance(described, exp.Query) else bound_expr
            self._rewrite_references(root, current_database, current_schema, live, skip_ids)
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
                constraint_target=(TEMP_CATALOG, TEMP_SCHEMA, t.physical_name),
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
        column_metadata = _extract_column_metadata(expression)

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

        _check_select_columns_named(expression)

        # Capture LIKE source before rewriting references so we can propagate its column metadata.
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
        if column_metadata:
            effects.column_metadata = _PendingColumnMetadata(target=resolved, columns=column_metadata)
        return resolved

    def _prepare_create_view(
        self,
        expression: exp.Create,
        current_database: str | None,
        current_schema: str | None,
        effects: _PendingEffects,
        skip_ids: set[int],
    ) -> None:
        _pop_create_comment(expression)
        target = _extract_target_table(expression.this)
        if target is None:
            return
        skip_ids.add(id(target))

        logical_name = _extract_logical_name(target, current_database, current_schema)
        if logical_name is None:
            return
        view = PermanentTable(*logical_name)
        if expression.args.get("exists") and self._store.permanent_relation_exists(*logical_name):
            # CREATE VIEW IF NOT EXISTS <existing> is a no-op; preserve existing metadata.
            return
        _check_select_columns_named(expression)
        effects.create_table = _PendingCreateTable(target=view)
        if column_metadata := _extract_column_metadata(expression):
            effects.column_metadata = _PendingColumnMetadata(target=view, columns=column_metadata)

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

        alter_kind: RelationKind = "VIEW" if str(expression.args.get("kind") or "").upper() == "VIEW" else "TABLE"
        # Snowflake checks the kind of the object the name resolves to, a temporary one first.
        found_kind = (
            resolved.kind
            if isinstance(resolved, TempTable)
            else self._store.permanent_relation_kind(*resolved.logical_name)
        )
        if found_kind is not None and found_kind != alter_kind:
            if alter_kind == "VIEW":
                # ALTER VIEW only gets here to RENAME, which Snowflake rejects on a table this way.
                raise snowflake.connector.errors.ProgrammingError(
                    msg="SQL compilation error:\nEmpty SQL statement.",
                    errno=900,
                    sqlstate="42601",
                )
            if not _is_rename(expression):
                # ALTER TABLE renames a view, but changes nothing else of one.
                raise snowflake.connector.errors.ProgrammingError(
                    msg=(
                        "SQL compilation error: "
                        f"Object found is of type '{found_kind}', not specified type '{alter_kind}'."
                    ),
                    errno=2203,
                    sqlstate="02000",
                )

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
                # ALTER ... IF EXISTS on a missing table or view renames nothing, so moves no metadata.
                if new_target.logical_name != resolved.logical_name and found_kind is not None:
                    effects.rename_perm = _PendingRenamePerm(old=resolved, new=new_target)
                return None, new_target

            self._prepare_alter_columns(expression, resolved, effects)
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
        self._prepare_alter_columns(expression, resolved, effects)
        return None, resolved

    def _prepare_alter_columns(self, expression: exp.Alter, target: ResolvedTable, effects: _PendingEffects) -> None:
        """Capture the column metadata an ALTER TABLE adds, changes, drops or renames."""
        actions = expression.args.get("actions") or []
        # ADD COLUMN IF NOT EXISTS leaves an existing column, and its metadata, as it is.
        kept = {
            action.name
            for action in actions
            if isinstance(action, exp.ColumnDef)
            and action.args.get("exists")
            and self._store.column_exists(target, action.name)
        }
        columns = [column for column in _extract_column_metadata(expression) if column.column_name not in kept]
        dropped = [
            column.name
            for action in actions
            if isinstance(action, exp.Drop) and str(action.args.get("kind") or "").upper() == "COLUMN"
            for column in action.args.get("tables") or []
        ]
        renamed = [
            (action.this.name, action.args["to"].name) for action in actions if isinstance(action, exp.RenameColumn)
        ]
        # SET DATA TYPE to a type without metadata drops what the column's old type had.
        retyped = {column.column_name for column in columns}
        dropped += [
            action.name
            for action in actions
            if isinstance(action, exp.AlterColumn) and action.args.get("dtype") and action.name not in retyped
        ]
        if columns or dropped or renamed:
            effects.column_metadata = _PendingColumnMetadata(
                target=target, columns=columns, dropped=dropped, renamed=renamed
            )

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
            like_columns = self._store.read_column_metadata(pending.like_source) if pending.like_source else []
            if isinstance(pending.target, TempTable):
                self._store.register_temp_table(pending.target, replaced=pending.replaced_temp)
            else:
                self._store.reset_permanent_table(pending.target)
            if like_columns:
                self._store.write_column_metadata(pending.target, like_columns)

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

        if (pending_columns := effects.column_metadata) is not None:
            for column in pending_columns.dropped:
                self._store.delete_column_metadata(pending_columns.target, column)
            for old, new in pending_columns.renamed:
                self._store.rename_column_metadata(pending_columns.target, old, new)
            if pending_columns.columns:
                self._store.write_column_metadata(pending_columns.target, pending_columns.columns)

        if self._store.initialized and not in_transaction:
            self._store.prune_orphaned_temps()


def _is_rename(expression: exp.Alter) -> bool:
    actions = expression.args.get("actions") or []
    return len(actions) == 1 and isinstance(actions[0], exp.AlterRename)


def _ident_name(identifier: Expr | None) -> str | None:
    if not isinstance(identifier, exp.Identifier):
        return None
    return identifier.name if identifier.quoted else identifier.name.upper()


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


def _check_select_columns_named(expression: exp.Create) -> None:
    """Reject a CTAS or view selecting an expression without a name for its column, as Snowflake does.

    Snowflake names a column after its alias or the column it selects, or takes its name from a column list. A
    UNION is the exception: its columns are named after its first query's expressions.
    """
    if isinstance(expression.this, exp.Schema) and expression.this.expressions:
        return
    query = expression.expression
    while isinstance(query, exp.Subquery):
        query = query.this
    if not isinstance(query, exp.Select):
        return
    for projection in query.expressions:
        inner = projection
        while isinstance(inner, exp.Paren):
            inner = inner.this
        if not isinstance(projection, exp.Alias) and not isinstance(
            inner, (exp.Column, exp.DynamicIdentifier, exp.Star, exp.Parameter)
        ):
            raise snowflake.connector.errors.ProgrammingError(
                msg="SQL compilation error:\nMissing column specification",
                errno=2022,
                sqlstate="42601",
            )


def _extract_column_metadata(expression: exp.Create | exp.Alter) -> list[ColumnMetadata]:
    """Extract the VARCHAR/TEXT lengths and declared semi-structured and timestamp types of a statement's columns."""
    # an explicit column list, eg: CREATE VIEW v (a, b) AS ..., names the query's columns by position
    listed: list[str] = []
    if isinstance(expression, exp.Create):
        schema = expression.this if isinstance(expression.this, exp.Schema) else None
        query = expression.expression
        # a column list's entries are ColumnDefs too when they have a COMMENT, but have no type
        if schema and any(isinstance(e, exp.ColumnDef) and e.args.get("kind") for e in schema.expressions):
            expressions = schema.expressions
        elif isinstance(query, Expr) and (select := query.find(exp.Select)):
            expressions = select.expressions
            listed = [e.name for e in schema.expressions] if schema else []
            if listed and (len(listed) != len(expressions) or any(e.is_star for e in expressions)):
                expressions = []
        else:
            expressions = []
    else:
        expressions = expression.args.get("actions") or []

    text_types = (exp.DataType.Type.VARCHAR, exp.DataType.Type.TEXT)
    columns: list[ColumnMetadata] = []
    for i, e in enumerate(expressions):
        if isinstance(e, (exp.ColumnDef, exp.AlterColumn)):
            declared = e.args.get("kind" if isinstance(e, exp.ColumnDef) else "dtype")
            dts = [declared] if isinstance(declared, exp.DataType) and declared.this in text_types else []
        else:
            # a CTAS or view column has the type it's cast to
            col = e.unalias()
            while isinstance(col, exp.Paren):
                col = col.this
            declared = col.to if isinstance(col, exp.Cast) else None
            dts = [dt for dt in e.find_all(exp.DataType) if dt.this in text_types]

        data_type = _declared_type(declared) if isinstance(declared, exp.DataType) else None
        if not (dts or data_type):
            continue

        if listed:
            col_name = listed[i]
        elif isinstance(e, exp.Alias):
            col_name = e.alias
        elif isinstance(e, (exp.ColumnDef, exp.AlterColumn, exp.Column)):
            col_name = e.name
        else:
            # Snowflake and DuckDB each name an unaliased expression, which a UNION may select, after its SQL
            continue
        if not col_name:
            continue

        if data_type:
            columns.append(ColumnMetadata(col_name, data_type=data_type))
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
        columns.append(ColumnMetadata(col_name, character_maximum_length=size))

    return columns


def _declared_type(data_type: exp.DataType) -> str | None:
    """The snowflake type a column was declared with, where DuckDB stores it as a type it shares with another."""
    if data_type.this == exp.DataType.Type.TIMESTAMPLTZ:
        return "TIMESTAMP_LTZ"
    if data_type.this == exp.DataType.Type.TIMESTAMPTZ:
        return "TIMESTAMP_TZ"
    return data_type.meta.get(SNOWFLAKE_TYPE)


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
