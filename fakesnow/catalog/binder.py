"""Unified session catalog: AST name binding, metadata persistence, stages, file formats, users, SHOW, DESCRIBE."""

from __future__ import annotations

import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING

import duckdb
import snowflake.connector.errors
import sqlglot
from duckdb import DuckDBPyConnection
from sqlglot import Expr, exp
from sqlglot.optimizer.scope import Scope, traverse_scope

from fakesnow.backend import ident_logical
from fakesnow.catalog.show import ShowQuery, build_show_query, describe_info_schema_sql, describe_table_sql
from fakesnow.catalog.store import (
    TEMP_CATALOG,
    TEMP_COLUMN_CATALOG_VIEW,
    TEMP_CONSTRAINTS_TABLE,
    TEMP_INFO_COLUMNS_VIEW,
    TEMP_INFO_LOAD_HISTORY_VIEW,
    TEMP_INFO_TABLES_VIEW,
    TEMP_SCHEMA,
    TEMP_TABLE_PREFIX,
    ColumnMetaIndex,
    DeclaredConstraint,
    LogicalName,
    PermanentTable,
    RelationKind,
    ResolvedTable,
    TableMetadataStore,
    TempTable,
    parts_from_var,
    stage_not_found_error,
)
from fakesnow.catalog.views import per_db_init_sql
from fakesnow.dialect import SNOWFLAKE_RESERVED_NAMES, FakesnowDuckDB, scope_tables
from fakesnow.lateral_temporal import dispatch_temporal_calls
from fakesnow.plan_types import column_meta_from_dtype, infer_column_types
from fakesnow.storage import StageStorage, is_table_stage
from fakesnow.temporal import enforce_dml_scale, reject_alter_non_literal_defaults, wrap_scaled_defaults
from fakesnow.types import ColumnMeta

if TYPE_CHECKING:
    from fakesnow.backend import DuckDBSession


@dataclass(frozen=True)
class BoundStatement:
    """Result of binding a normalized statement against the session catalog."""

    expression: Expr
    target: ResolvedTable | None
    _commit: Callable[[bool], None]
    no_op: bool = False
    status_message: str | None = None
    switch_to_schema: tuple[str, str] | None = None

    def commit(self, *, in_transaction: bool) -> None:
        self._commit(in_transaction)


class Catalog(TableMetadataStore):
    """Unified per-session catalog owning all Snowflake namespaces, metadata, stages, formats, users, SHOW & DESCRIBE.

    All methods operate in logical Snowflake identifiers; DuckDB PUA encoding is confined to
    the DuckDB storage boundary (TableMetadataStore, views, show, backend, FakesnowDuckDB).
    """

    def __init__(self, duck_conn: DuckDBPyConnection, meta_index: ColumnMetaIndex) -> None:
        super().__init__(duck_conn, meta_index)
        self._session_id = uuid.uuid4().hex

    def init_database(self, duck: DuckDBSession, logical_db: str) -> None:
        """Initialize a newly attached database with PUBLIC and Snowflake INFORMATION_SCHEMA views."""
        existed = duck.has_exact_schema(logical_db, "_fs_information_schema")
        if not existed:
            duck.create_schema(logical_db, "PUBLIC")
        duck.raw.execute(per_db_init_sql(logical_db))
        self.refresh_columns_ext_view()
        if existed:
            self.seed_database_column_meta(logical_db)

    def resolve_stage_storage(self, database: str, schema: str, stage_name: str) -> str:
        """Resolve a named or table stage to its storage key (for PUT / LIST)."""
        fqname = f"{database}.{schema}.{stage_name}"
        if is_table_stage(stage_name):
            table_name = stage_name[1:]
            if temp := self.resolve_qualified_temp(database, schema, table_name):
                return f"{self._session_id}.{temp.temp_id}.%"
            if self.permanent_table_exists_exact(database, schema, table_name):
                return fqname
            raise stage_not_found_error(fqname)

        if self.lookup_named_stage_url(database, schema, stage_name) is None:
            raise stage_not_found_error(fqname)
        return fqname

    def resolve_stage_url_for_copy(
        self,
        var: str,
        current_database: str | None,
        current_schema: str | None,
        target: ResolvedTable,
        storage: StageStorage,
    ) -> tuple[str, str]:
        """Resolve a stage reference (without leading '@') to (stage_root_or_url, subpath) for COPY INTO."""
        stage_var, _, path = var.partition("/")
        database, schema, stage_name = parts_from_var(stage_var, current_database, current_schema)
        fqname = f"{database}.{schema}.{stage_name}"

        if is_table_stage(stage_name):
            storage_key = self.resolve_stage_storage(database, schema, stage_name)
            owner = (database, schema, stage_name[1:])
            if owner != (target.database, target.schema, target.table):
                raise snowflake.connector.errors.ProgrammingError(
                    msg=(
                        f"SQL compilation error:\nAccess to the stage area of a table ({owner[2]}) "
                        f"with the schema of another table ({target.table}) is not allowed."
                    ),
                    errno=1023,
                    sqlstate="42601",
                )
            url = storage.internal_dir(storage_key)
        else:
            named_url = self.lookup_named_stage_url(database, schema, stage_name)
            if named_url is None:
                raise stage_not_found_error(fqname)
            url = named_url or storage.internal_dir(fqname)

        return url, path

    # --- SHOW and DESCRIBE ---

    def build_show_query(
        self,
        expression: Expr,
        current_database: str | None,
        current_schema: str | None,
        params: Sequence[object] | dict[object, object] | None = None,
    ) -> ShowQuery:
        return build_show_query(
            expression,
            current_database,
            current_schema,
            self,
            lambda table: self._resolve_table(table, current_database, current_schema, self.live_temp_tables()),
            params,
        )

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
                source=f"{TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_COLUMN_CATALOG_VIEW}",
                constraint_source=f"{TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_CONSTRAINTS_TABLE}",
                constraint_where=f"temp_id = {exp.Literal.string(t.temp_id).sql(dialect='duckdb')}",
            )

        table = bound.expression.find(exp.Table)
        assert table is not None
        catalog = ident_logical(table.args.get("catalog")) or current_database
        schema = ident_logical(table.args.get("db")) or current_schema
        if schema == "_FS_INFORMATION_SCHEMA":
            return describe_info_schema_sql(schema, table.name)
        return describe_table_sql(catalog, schema, ident_logical(table.this) or table.name)

    # --- AST binding & metadata lifecycle ---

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
        name = ident_logical(table.this)
        if not name:
            return None

        catalog = ident_logical(table.args.get("catalog"))
        db = ident_logical(table.args.get("db"))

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

        candidates = [current_schema] if current_schema else []
        if allow_public_fallback and "PUBLIC" not in candidates:
            candidates.append("PUBLIC")
        for idx, cand_schema in enumerate(candidates):
            if temp := live_by_name.get((current_database, cand_schema, name)):
                return temp
            # Check permanent relation before continuing to the next schema in SEARCH_PATH,
            # because a permanent object in $current shadows a temp or permanent object in $public.
            if (len(candidates) > 1 or idx > 0) and self.permanent_relation_exists(current_database, cand_schema, name):
                return PermanentTable(current_database, cand_schema, name, from_public_fallback=idx > 0)

        return PermanentTable(current_database, current_schema, name) if current_schema else None

    def prepare(
        self,
        expression: Expr,
        current_database: str | None,
        current_schema: str | None,
        params: Sequence[object] | dict[object, object] | None = None,
    ) -> BoundStatement:
        """Bind a normalized Snowflake AST and capture pending metadata effects."""
        effects: list[Callable[[], None]] = []
        resolved_target: ResolvedTable | None = None
        infer_source: Expr | None = None
        status_message: str | None = None

        def _commit(in_transaction: bool) -> None:
            for op in effects:
                op()
            if self.initialized and not in_transaction:
                self.prune_orphaned_temps()

        def make_bound(
            target: ResolvedTable | None,
            *,
            no_op: bool = False,
            switch_to_schema: tuple[str, str] | None = None,
        ) -> BoundStatement:
            return BoundStatement(
                expression=expression,
                target=target,
                _commit=_commit,
                no_op=no_op,
                status_message=status_message,
                switch_to_schema=switch_to_schema,
            )

        live = self.live_temp_tables()
        skip_ids: set[int] = set()

        # 1. Statement targets (must be classified distinctly from query sources).
        if isinstance(expression, exp.Create) and (create_kind := str(expression.args.get("kind") or "").upper()) in (
            "TABLE",
            "VIEW",
        ):
            resolved_target, infer_source, table_already_exists = self._prepare_create_relation(
                expression,
                current_database,
                current_schema,
                live,
                effects,
                skip_ids,
                is_temporary=bool(expression.find(exp.TemporaryProperty)),
                kind="VIEW" if create_kind == "VIEW" else "TABLE",
            )
            if table_already_exists and resolved_target is not None:
                status_message = f"{resolved_target.table} already exists, statement succeeded."
        elif (
            isinstance(expression, exp.Comment)
            and str(expression.args.get("kind") or "").upper() == "TABLE"
            and isinstance(expression.this, exp.Table)
            and isinstance(comment_expr := expression.args.get("expression"), (exp.Literal, exp.RawString, exp.Var))
        ):
            is_noop, resolved_target = self._prepare_table_comment(
                expression.this,
                comment_expr.this,
                if_exists=bool(expression.args.get("exists")),
                current_database=current_database,
                current_schema=current_schema,
                live=live,
                effects=effects,
            )
            if is_noop:
                return make_bound(resolved_target, no_op=True)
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
            if (
                drop_kind == "TABLE"
                and expression.args.get("exists")
                and isinstance(resolved_target, PermanentTable)
                and not self.permanent_relation_exists(
                    resolved_target.database, resolved_target.schema, resolved_target.table
                )
            ):
                status_message = f"Drop statement executed successfully ({resolved_target.table} already dropped)."
        elif (
            isinstance(expression, exp.Drop)
            and str(expression.args.get("kind") or "").upper() == "SCHEMA"
            and (drop_table := expression.find(exp.Table)) is not None
            and (drop_schema := ident_logical(drop_table.args.get("db")))
            and (drop_db := (drop_catalog := ident_logical(drop_table.args.get("catalog"))) or current_database)
        ):
            if drop_catalog and not self.show_database_exists(drop_catalog):
                raise snowflake.connector.errors.ProgrammingError(
                    msg=f"SQL compilation error:\nDatabase '{drop_catalog}' does not exist or not authorized.",
                    errno=2003,
                    sqlstate="02000",
                )
            effects.append(partial(self.delete_schema_meta, drop_db, drop_schema))
        elif isinstance(expression, exp.Alter) and (
            (alter_kind := str(expression.args.get("kind") or "").upper()) == "TABLE"
            or (alter_kind == "VIEW" and _alter_rename_target(expression) is not None)
        ):
            is_noop, resolved_target = self._prepare_alter(
                expression, current_database, current_schema, live, effects, skip_ids
            )
            if is_noop:
                return make_bound(resolved_target, no_op=True)
        elif isinstance(expression, exp.Alter) and str(expression.args.get("kind") or "").upper() == "SCHEMA":
            is_noop, switch_to_schema = self._prepare_alter_schema(
                expression, current_database, current_schema, effects
            )
            if is_noop:
                return make_bound(None, no_op=True, switch_to_schema=switch_to_schema)
        elif isinstance(expression, exp.TruncateTable):
            self._prepare_truncate(expression, current_database, current_schema, live, skip_ids)
        elif isinstance(expression, exp.Describe) and str(expression.args.get("kind") or "").upper() in (
            "TABLE",
            "VIEW",
        ):
            resolved_target = self._prepare_describe(expression, current_database, current_schema, live, skip_ids)
        elif isinstance(expression, (exp.Copy, exp.Insert)):
            resolved_target = self._prepare_dml_target(
                expression, current_database, current_schema, live, skip_ids, allow_alias=False
            )
        elif isinstance(expression, (exp.Update, exp.Delete, exp.Merge)):
            resolved_target = self._prepare_dml_target(
                expression, current_database, current_schema, live, skip_ids, allow_alias=True
            )

        # 2. Query sources, subqueries, JOINs, LIKE/USING sources, and INFORMATION_SCHEMA overlays.
        if self.initialized or (current_database and current_schema and current_schema != "PUBLIC"):
            self._rewrite_references(expression, current_database, current_schema, live, skip_ids)

        # Dispatch lateral-alias temporal calls before DESCRIBE / enforce_dml_scale / infer_column_types / CTAS.
        expression = dispatch_temporal_calls(self._duck_conn, expression, params)
        if infer_source is not None and isinstance(expression, exp.Create):
            infer_source = expression.expression

        # Enforce scaled temporal casts after source binding so DESCRIBE sees rewritten temp/public tables.
        if isinstance(expression, (exp.Insert, exp.Update, exp.Merge)) and resolved_target is not None:
            self.enforce_dml_scale(expression, resolved_target)

        # 3. Pre-execution type inference for CTAS/CREATE VIEW so self-referential CREATE OR REPLACE
        #    still sees the prior relation's schema and metadata before DuckDB replaces it.
        if infer_source is not None and resolved_target is not None:
            inferred = infer_column_types(
                self._duck_conn,
                self,
                infer_source,
                current_database=current_database,
                current_schema=current_schema,
            )
            if inferred and any(inferred):
                effects.append(partial(self._write_inferred_column_meta, resolved_target, inferred))

        return make_bound(resolved_target)

    def _write_inferred_column_meta(self, target: ResolvedTable, inferred: Sequence[ColumnMeta]) -> None:
        """Persist inferred erased Snowflake column metadata for a newly created CTAS table or view."""
        described = self.table_columns(target)
        if len(described) != len(inferred):
            return
        metas = {
            col_name: constrained
            for (col_name, duck_type), meta in zip(described, inferred, strict=True)
            if (constrained := meta.for_duckdb_type(duck_type))
        }
        if metas:
            self.write_column_meta(target, metas)

    def _prepare_create_relation(
        self,
        expression: exp.Create,
        current_database: str | None,
        current_schema: str | None,
        live: dict[LogicalName, TempTable],
        effects: list[Callable[[], None]],
        skip_ids: set[int],
        *,
        is_temporary: bool,
        kind: RelationKind = "TABLE",
    ) -> tuple[ResolvedTable | None, Expr | None, bool]:
        target = _extract_target_table(expression.this)
        if target is None:
            return None, None, False
        skip_ids.add(id(target))

        # Always strip Snowflake's COMMENT = ... property before DuckDB sees the statement.
        comment = _pop_create_comment(expression)
        column_meta = _extract_column_meta(expression) if kind == "TABLE" else {}
        if kind == "TABLE" and isinstance(expression.this, exp.Schema):
            wrap_scaled_defaults(expression.this.expressions)
        # Snowflake enforces constraints on hybrid tables but only records them on standard tables, so
        # both kinds are recorded and only the standard ones are taken away from duckdb.
        constraints = (
            _extract_constraints(expression, strip=not expression.find(exp.HybridProperty)) if kind == "TABLE" else []
        )

        table_name = ident_logical(target.this)
        db = ident_logical(target.args.get("catalog")) or current_database
        schema = ident_logical(target.args.get("db")) or current_schema
        if not (db and schema and table_name):
            return None, None, False
        if expression.find(exp.HybridProperty):
            constraints = _name_hybrid_indexes(constraints, table_name)

        if_not_exists = bool(expression.args.get("exists"))
        replaced_temp: TempTable | None = None

        if is_temporary:
            schema_oid = self.schema_oid(db, schema)
            if schema_oid is None:
                raise snowflake.connector.errors.ProgrammingError(
                    msg=f"SQL compilation error:\nSchema '{db}.{schema}' does not exist or not authorized.",
                    errno=2003,
                    sqlstate="42S02",
                )

            existing = live.get((db, schema, table_name))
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
                    return existing, None, kind == "TABLE"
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
            existing_kind = self.permanent_relation_kind(db, schema, table_name)
            if existing_kind is not None:
                if existing_kind != kind:
                    raise snowflake.connector.errors.ProgrammingError(
                        msg=f"SQL compilation error:\nObject '{table_name}' already exists as {existing_kind}",
                        errno=1998,
                        sqlstate="42710",
                    )
                if if_not_exists:
                    # DuckDB treats CREATE TABLE/VIEW IF NOT EXISTS <existing> as a no-op; preserve existing metadata.
                    return resolved, None, kind == "TABLE"

        # Capture LIKE source before rewriting references so we can propagate VARCHAR(N) lengths and TZ types.
        like_source = (
            self._resolve_table(like_prop.this, current_database, current_schema, live)
            if kind == "TABLE"
            and (like_prop := expression.find(exp.LikeProperty))
            and isinstance(like_prop.this, exp.Table)
            else None
        )

        def _commit_create() -> None:
            like_meta = self.read_column_meta(like_source) if like_source is not None else {}
            if isinstance(resolved, TempTable):
                self.register_temp_table(resolved, replaced=replaced_temp)
            elif kind == "VIEW":
                self.delete_permanent_table_meta(resolved)
            else:
                self.reset_permanent_table(resolved)
            if like_meta:
                self.write_column_meta(resolved, like_meta)

        effects.append(_commit_create)
        if comment is not None and (kind == "TABLE" or is_temporary):
            effects.append(partial(self.write_table_comment, resolved, comment))
        if column_meta:
            effects.append(partial(self.write_column_meta, resolved, column_meta))
        if constraints:
            effects.append(partial(self.write_constraints, resolved, constraints))
        has_col_defs = isinstance(expression.this, exp.Schema) and any(
            isinstance(e, exp.ColumnDef) and e.kind is not None for e in expression.this.expressions
        )
        infer_source = expression.expression if isinstance(expression.expression, Expr) and not has_col_defs else None
        return resolved, infer_source, False

    def _prepare_table_comment(
        self,
        target: exp.Table,
        comment: str,
        *,
        if_exists: bool,
        current_database: str | None,
        current_schema: str | None,
        live: dict[LogicalName, TempTable],
        effects: list[Callable[[], None]],
    ) -> tuple[bool, ResolvedTable | None]:
        # DDL operates only in $current when unqualified (never falls back to $public).
        resolved = self._resolve_table(target, current_database, current_schema, live, allow_public_fallback=False)
        if resolved is None:
            return False, None

        if isinstance(resolved, PermanentTable) and not self.permanent_relation_exists(
            resolved.database, resolved.schema, resolved.table
        ):
            if if_exists:
                return True, None
            raise snowflake.connector.errors.ProgrammingError(
                msg=(
                    "SQL compilation error:\n"
                    f"Table '{resolved.database}.{resolved.schema}.{resolved.table}' does not exist or not authorized."
                ),
                errno=2003,
                sqlstate="42S02",
            )

        effects.append(
            partial(self.write_table_comment, resolved, comment, touch_last_altered=isinstance(resolved, TempTable))
        )
        return True, resolved

    def _prepare_drop(
        self,
        expression: exp.Drop,
        drop_kind: RelationKind,
        current_database: str | None,
        current_schema: str | None,
        live: dict[LogicalName, TempTable],
        effects: list[Callable[[], None]],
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
            if (drop_catalog := ident_logical(table.args.get("catalog"))) and not self.show_database_exists(
                drop_catalog
            ):
                raise snowflake.connector.errors.ProgrammingError(
                    msg=f"SQL compilation error:\nDatabase '{drop_catalog}' does not exist or not authorized.",
                    errno=2003,
                    sqlstate="02000",
                )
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
                effects.append(partial(self.remove_temp_table, resolved, drop_physical=False))
            else:
                effects.append(partial(self.delete_permanent_table_meta, resolved))
            if first_target is None:
                first_target = resolved
        return first_target

    def _prepare_alter(
        self,
        expression: exp.Alter,
        current_database: str | None,
        current_schema: str | None,
        live: dict[LogicalName, TempTable],
        effects: list[Callable[[], None]],
        skip_ids: set[int],
    ) -> tuple[bool, ResolvedTable | None]:
        """Prepare ALTER TABLE, returning (is_noop, target) for catalog-only operations."""
        target = expression.this
        if not isinstance(target, exp.Table):
            return False, None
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
            return False, None

        alter_kind = str(expression.args.get("kind") or "").upper()
        rename_target = _alter_rename_target(expression)
        # Snowflake's ALTER TABLE ... RENAME TO renames a view too
        renames_view = (
            alter_kind == "TABLE"
            and all(key in ("this", "kind", "exists", "actions") for key, value in expression.args.items() if value)
            and _is_plain_name(target)
            and _is_plain_name(rename_target)
            and bool(rename_target and rename_target.parent and rename_target.parent.meta.get("to"))
        )
        if isinstance(resolved, TempTable) and resolved.kind != alter_kind and not renames_view:
            raise snowflake.connector.errors.ProgrammingError(
                msg=(
                    "SQL compilation error: "
                    f"Object found is of type '{resolved.kind}', not specified type '{alter_kind}'."
                ),
                errno=2203,
                sqlstate="02000",
            )

        self._prepare_alter_actions(expression, resolved, effects)
        actions = expression.args.get("actions") or []
        if not actions:
            # every action only declared a constraint, which Snowflake records without enforcing
            return True, resolved

        if rename_target and (new_name := ident_logical(rename_target.this)):
            if isinstance(resolved, PermanentTable):
                new_db = ident_logical(rename_target.args.get("catalog")) or resolved.database
                new_schema = ident_logical(rename_target.args.get("db")) or resolved.schema
                new_target = PermanentTable(new_db, new_schema, new_name)
                if alter_kind == "TABLE" and (new_db, new_schema) != (resolved.database, resolved.schema):
                    if not self.permanent_relation_exists(resolved.database, resolved.schema, resolved.table):
                        if expression.args.get("exists"):
                            return True, new_target
                        raise snowflake.connector.errors.ProgrammingError(
                            msg=(
                                "SQL compilation error:\n"
                                f"Table '{resolved.database}.{resolved.schema}.{resolved.table}' "
                                "does not exist or not authorized."
                            ),
                            errno=2003,
                            sqlstate="42S02",
                        )
                    if self.schema_oid(new_db, new_schema) is None:
                        raise snowflake.connector.errors.ProgrammingError(
                            msg=(
                                "SQL compilation error:\n"
                                f"Schema '{new_db}.{new_schema}' does not exist or not authorized."
                            ),
                            errno=2003,
                            sqlstate="42S02",
                        )
                    if self.permanent_relation_exists(new_db, new_schema, new_name):
                        raise snowflake.connector.errors.ProgrammingError(
                            msg=f"SQL compilation error:\nObject '{new_name}' already exists.",
                            errno=2002,
                            sqlstate="42710",
                        )
                    effects.append(partial(self.move_permanent_table, resolved, new_target))
                    return True, new_target
                # DuckDB's ALTER TABLE/VIEW RENAME keeps permanent relations in the same database and schema.
                # ALTER ... IF EXISTS on a missing relation renames nothing, so move no metadata.
                if new_name != resolved.table and self.permanent_relation_exists(
                    resolved.database, resolved.schema, resolved.table
                ):
                    effects.append(partial(self.rename_permanent_table_meta, resolved, new_target))
                return False, new_target

            new_db = ident_logical(rename_target.args.get("catalog")) or resolved.database
            new_schema = ident_logical(rename_target.args.get("db")) or resolved.schema
            new_schema_oid = self.schema_oid(new_db, new_schema)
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
            effects.append(partial(self.rename_temp_table, renamed))
            return True, renamed

        if isinstance(resolved, TempTable):
            _rewrite_to_temp(target, resolved.physical_name, alias=None)
            effects.append(partial(self.touch_temp_last_altered, resolved.temp_id))
        existing_cols = (
            self.relation_columns(resolved)
            if any(isinstance(a, exp.ColumnDef) and a.args.get("exists") for a in actions)
            else None
        )
        column_meta = _extract_column_meta(expression, existing_cols)
        if column_meta:
            effects.append(partial(self.write_column_meta, resolved, column_meta))
        reject_alter_non_literal_defaults(actions)
        return False, resolved

    def _prepare_alter_schema(
        self,
        expression: exp.Alter,
        current_database: str | None,
        current_schema: str | None,
        effects: list[Callable[[], None]],
    ) -> tuple[bool, tuple[str, str] | None]:
        actions = expression.args.get("actions") or []
        if not (
            isinstance(expression.this, exp.Table)
            and len(actions) == 1
            and isinstance(actions[0], exp.AlterRename)
            and isinstance(actions[0].this, exp.Table)
        ):
            return False, None

        old_tbl = expression.this
        new_tbl = actions[0].this
        old_db = ident_logical(old_tbl.args.get("catalog")) or current_database
        old_schema = ident_logical(old_tbl.args.get("db"))
        new_db = ident_logical(new_tbl.args.get("catalog")) or old_db
        new_schema = ident_logical(new_tbl.args.get("db"))
        if not old_db or not old_schema or not new_db or not new_schema:
            return False, None

        if new_db.upper() != old_db.upper():
            raise snowflake.connector.errors.ProgrammingError(
                msg="SQL compilation error:\nCannot rename schema across databases.",
                errno=2003,
                sqlstate="42000",
            )

        if self.schema_oid(old_db, old_schema) is None:
            if expression.args.get("exists"):
                return True, None
            raise snowflake.connector.errors.ProgrammingError(
                msg=f"SQL compilation error:\nSchema '{old_db}.{old_schema}' does not exist or not authorized.",
                errno=2003,
                sqlstate="42S02",
            )

        if old_schema == new_schema:
            return True, None

        if self.schema_oid(old_db, new_schema) is not None:
            raise snowflake.connector.errors.ProgrammingError(
                msg=f"SQL compilation error:\nObject '{new_schema}' already exists.",
                errno=2002,
                sqlstate="42710",
            )

        effects.append(partial(self.rename_schema, old_db, old_schema, new_schema))
        switch_to_schema: tuple[str, str] | None = None
        if (
            current_database is not None
            and current_schema is not None
            and old_db.upper() == current_database.upper()
            and old_schema == current_schema
        ):
            switch_to_schema = (old_db, new_schema)
        return True, switch_to_schema

    def _prepare_alter_actions(
        self, expression: exp.Alter, target: ResolvedTable, effects: list[Callable[[], None]]
    ) -> None:
        """Record constraint and column metadata changes across ALTER TABLE actions.

        Snowflake enforces constraints on hybrid tables and only records them on standard tables, so
        duckdb holding constraints for the table is what tells the two apart.
        """
        enforce = self.has_enforced_constraints(target)
        actions = expression.args.get("actions") or []
        kept: list[Expr] = []

        for action in actions:
            if isinstance(action, exp.AddConstraint):
                constraints, foreign_key = _table_constraints(action.expressions)
                if not constraints and not foreign_key:
                    kept.append(action)
                    continue
                if constraints:
                    if enforce:
                        constraints = _name_hybrid_indexes(constraints, target.table)
                    effects.append(partial(self.write_constraints, target, constraints))
                if not enforce:
                    continue
            elif isinstance(action, exp.RenameColumn):
                old = _column_name(action.args.get("this"))
                new = _column_name(action.args.get("to"))
                if old and new:
                    effects.append(partial(self.rename_constraint_column, target, old, new))
                    effects.append(partial(self.rename_column_meta, target, old, new))
            elif isinstance(action, exp.Drop) and str(action.args.get("kind") or "").upper() == "COLUMN":
                columns = [name for name in (_column_name(t) for t in action.args.get("tables") or []) if name]
                if columns:
                    effects.append(partial(self.delete_constraint_columns, target, columns))
                    effects.append(partial(self.delete_column_meta, target, columns))
            kept.append(action)

        expression.set("actions", kept)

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
        if ident_logical(table.args.get("db")) == "_FS_INFORMATION_SCHEMA":
            return None

        resolved = self._resolve_table(table, current_database, current_schema, live)
        if resolved is not None:
            _rewrite_table_ref(table, resolved)
        return resolved

    def _prepare_dml_target(
        self,
        expression: exp.Copy | exp.Insert | exp.Update | exp.Delete | exp.Merge,
        current_database: str | None,
        current_schema: str | None,
        live: dict[LogicalName, TempTable],
        skip_ids: set[int],
        *,
        allow_alias: bool,
    ) -> ResolvedTable | None:
        target = _extract_target_table(expression.this)
        if target is None:
            return None
        skip_ids.add(id(target))

        resolved = self._resolve_table(target, current_database, current_schema, live)
        if resolved is not None:
            _rewrite_table_ref(target, resolved, expression, allow_alias=allow_alias)
        return resolved

    def _describe_query_columns(self, query: Expr) -> list[str] | None:
        desc_query = query.copy()
        for ph in list(desc_query.find_all(exp.Placeholder)):
            ph.replace(exp.Null())
        sql = desc_query.sql(dialect=FakesnowDuckDB)
        if not sql:
            return None
        try:
            rows = self._duck_conn.execute(f"DESCRIBE {sql}").fetchall()
        except duckdb.Error:
            return None
        return [str(r[0]) for r in rows]

    def enforce_dml_scale(
        self,
        statements: exp.Insert | exp.Update | exp.Merge | Sequence[exp.Insert],
        target: ResolvedTable,
    ) -> None:
        """Cast values written into scaled temporal columns so SQL sees Snowflake-floored precision."""
        if not self.may_have_scaled_columns(target):
            return
        metas = self.read_column_meta(target)
        if not any(m.scale is not None for m in metas.values()):
            return
        enforce_dml_scale(
            statements,
            self.table_columns(target),
            metas,
            self._describe_query_columns,
        )

    def _rewrite_references(
        self,
        expression: Expr,
        current_database: str | None,
        current_schema: str | None,
        live: dict[LogicalName, TempTable],
        skip_ids: set[int],
    ) -> None:
        # 1. Scope-based query sources (SELECT, JOIN, subqueries, CTE bodies, UPDATE FROM, DELETE/MERGE USING).
        for scope in traverse_scope(expression):
            self._rewrite_scope_sources(scope, expression, current_database, current_schema, live, skip_ids)

        # 2. Non-SELECT table sources not exposed by traverse_scope (LIKE, CLONE).
        for table in list(expression.find_all(exp.Table)):
            if id(table) in skip_ids or not isinstance(table.this, exp.Identifier):
                continue
            parent = table.parent
            if isinstance(parent, (exp.Clone, exp.LikeProperty)):
                skip_ids.add(id(table))
                if resolved := self._resolve_table(table, current_database, current_schema, live):
                    _rewrite_table_ref(table, resolved)

    def _rewrite_scope_sources(
        self,
        scope: Scope,
        statement: Expr,
        current_database: str | None,
        current_schema: str | None,
        live: dict[LogicalName, TempTable],
        skip_ids: set[int],
    ) -> None:
        tables = [
            table
            for table in scope_tables(scope)
            if id(table) not in skip_ids and isinstance(table.this, exp.Identifier)
        ]
        if not tables:
            return

        # For UPDATE ... FROM and DELETE ... USING, SQLGlot wraps the FROM/USING table in a
        # scope whose expression is the Table itself; walk the enclosing statement to reach
        # SET/WHERE column qualifiers.
        col_root = scope.expression if isinstance(scope.expression, exp.Select) else statement

        for table in tables:
            skip_ids.add(id(table))
            if self.initialized and self._overlay_info_schema_table(table, current_database):
                continue

            if resolved := self._resolve_table(table, current_database, current_schema, live):
                # Hygienic implicit alias preservation: keeps unqualified t.col valid in DuckDB
                # and matches Snowflake's duplicate-alias rejection for unaliased same-name joins.
                _rewrite_table_ref(table, resolved, col_root, allow_alias=True)

    def _overlay_info_schema_table(self, table: exp.Table, current_database: str | None) -> bool:
        name = ident_logical(table.this)
        if ident_logical(table.args.get("db")) != "_FS_INFORMATION_SCHEMA" or name not in {
            "_FS_TABLES",
            "_FS_COLUMNS",
            "_FS_LOAD_HISTORY",
        }:
            return False
        catalog = ident_logical(table.args.get("catalog")) or current_database
        if not catalog:
            return True

        alias = table.args.get("alias")
        perm_ref = table.copy()
        perm_ref.set("alias", None)
        catalog_lit = exp.Literal.string(catalog).sql(dialect="duckdb")
        if name == "_FS_LOAD_HISTORY":
            temp_sql = (
                f"SELECT SCHEMA_NAME, FILE_NAME, TABLE_NAME, LAST_LOAD_TIME, STATUS, "
                f"ROW_COUNT, ROW_PARSED, FIRST_ERROR_MESSAGE, FIRST_ERROR_LINE_NUMBER, "
                f"FIRST_ERROR_CHARACTER_POSITION, FIRST_ERROR_COL_NAME, ERROR_COUNT, ERROR_LIMIT "
                f"FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{TEMP_INFO_LOAD_HISTORY_VIEW} "
                f"WHERE DATABASE_NAME = {catalog_lit}"
            )
        else:
            temp_view = TEMP_INFO_TABLES_VIEW if name == "_FS_TABLES" else TEMP_INFO_COLUMNS_VIEW
            temp_sql = f"SELECT * FROM {TEMP_CATALOG}.{TEMP_SCHEMA}.{temp_view} WHERE TABLE_CATALOG = {catalog_lit}"
        subquery = exp.Subquery(
            this=exp.union(
                exp.select(exp.Star()).from_(perm_ref),
                sqlglot.parse_one(temp_sql, read="duckdb"),
                distinct=False,
            ),
            alias=alias or exp.TableAlias(this=exp.Identifier(this=name, quoted=False)),
        )
        table.replace(subquery)
        return True


def _alter_rename_target(expression: exp.Alter) -> exp.Table | None:
    actions = expression.args.get("actions") or []
    if len(actions) == 1 and isinstance(actions[0], exp.AlterRename) and isinstance(actions[0].this, exp.Table):
        return actions[0].this
    return None


def _is_plain_name(table: exp.Table | None) -> bool:
    """Whether a table is named only by non-empty identifiers, without dropped IDENTIFIER() parts or extra clauses."""
    return (
        table is not None
        and table.this is not None
        and not table.meta.get("identifier")
        and all(
            key in ("this", "db", "catalog")
            and isinstance(value, exp.Identifier)
            and value.name
            and (value.quoted or value.name.lower() not in SNOWFLAKE_RESERVED_NAMES)
            for key, value in table.args.items()
            if value is not None
        )
    )


def _extract_target_table(node: Expr | None) -> exp.Table | None:
    if isinstance(node, exp.Schema):
        node = node.this
    return node if isinstance(node, exp.Table) else None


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


def _extract_column_meta(
    expression: exp.Create | exp.Alter,
    existing_columns: set[str] | None = None,
) -> dict[str, ColumnMeta]:
    """Extract DuckDB-erased column metadata from DDL column definitions and ALTER COLUMN actions.

    Only non-default overrides are emitted for CREATE / ADD COLUMN; ALTER COLUMN SET DATA TYPE
    emits an empty ColumnMeta() so write_column_meta clears prior overrides.
    For ADD COLUMN IF NOT EXISTS on an existing column, skip emitting metadata.
    """
    if isinstance(expression, exp.Create):
        expressions = expression.this.expressions if isinstance(expression.this, exp.Schema) else []
    else:
        expressions = expression.args.get("actions") or []

    metas: dict[str, ColumnMeta] = {}
    for e in expressions:
        if isinstance(e, exp.ColumnDef) and isinstance(e.kind, exp.DataType) and (col_name := ident_logical(e.this)):
            if e.args.get("exists") and existing_columns and col_name in existing_columns:
                continue
            meta = column_meta_from_dtype(e.kind)
            if meta:
                metas[col_name] = meta
        elif (
            isinstance(e, exp.AlterColumn)
            and isinstance(dtype := e.args.get("dtype"), exp.DataType)
            and (col_name := _column_name(e.this))
        ):
            metas[col_name] = column_meta_from_dtype(dtype)

    return metas


def _set_temp_target(table: exp.Table, physical_name: str) -> None:
    table.set("catalog", None)
    table.set("db", None)
    table.set("this", exp.Identifier(this=physical_name, quoted=False))


def _rewrite_to_temp(table: exp.Table, physical_name: str, *, alias: exp.TableAlias | None) -> None:
    table.set("catalog", exp.Identifier(this=TEMP_CATALOG, quoted=False))
    table.set("db", exp.Identifier(this=TEMP_SCHEMA, quoted=False))
    table.set("this", exp.Identifier(this=physical_name, quoted=False))
    table.set("alias", alias)


def _rewrite_table_ref(
    table: exp.Table,
    resolved: ResolvedTable,
    col_root: Expr | None = None,
    *,
    allow_alias: bool = False,
) -> None:
    if isinstance(resolved, TempTable):
        orig_catalog = ident_logical(table.args.get("catalog"))
        orig_db = ident_logical(table.args.get("db"))
        alias = table.args.get("alias")
        if allow_alias and alias is None:
            alias = exp.TableAlias(this=exp.Identifier(this=resolved.table, quoted=True))
        _rewrite_to_temp(table, resolved.physical_name, alias=alias if allow_alias else None)
        if allow_alias and col_root is not None:
            bound_alias = ident_logical(alias.this) if isinstance(alias, exp.TableAlias) else resolved.table
            assert bound_alias is not None
            _strip_qualified_column_prefixes(col_root, orig_catalog, orig_db, resolved.table, bound_alias)
    elif resolved.from_public_fallback:
        table.set("catalog", exp.Identifier(this=resolved.database, quoted=True))
        table.set("db", exp.Identifier(this=resolved.schema, quoted=True))
        table.set("this", exp.Identifier(this=resolved.table, quoted=True))


def _extract_constraints(expression: exp.Create, *, strip: bool) -> list[DeclaredConstraint]:
    """Read PRIMARY KEY and UNIQUE constraints declared on a CREATE TABLE, optionally stripping them.

    Snowflake records PRIMARY KEY, UNIQUE and FOREIGN KEY constraints on standard tables but only
    enforces NOT NULL (which a CREATE TABLE primary key implies), while hybrid tables enforce them
    in DuckDB as well as recording them.
    """
    schema = expression.this
    if not isinstance(schema, exp.Schema):
        return []

    constraints: list[DeclaredConstraint] = []
    pk_cols: set[str] = set()

    for node in list(schema.expressions):
        table_constraints, foreign_key = _table_constraints([node])
        if not table_constraints and not foreign_key:
            continue
        constraints.extend(table_constraints)
        if strip:
            for c in table_constraints:
                if c.constraint_type == "PRIMARY KEY":
                    pk_cols.update(c.columns)
            node.pop()

    for column in schema.find_all(exp.ColumnDef):
        needs_not_null = strip and column.this.name in pk_cols
        for constraint in list(column.args.get("constraints") or []):
            kind = constraint.args.get("kind")
            if isinstance(kind, exp.PrimaryKeyColumnConstraint):
                constraints.append(DeclaredConstraint("PRIMARY KEY", (column.this.name,)))
                if strip:
                    needs_not_null = True
                    constraint.pop()
            elif isinstance(kind, exp.UniqueColumnConstraint):
                constraints.append(DeclaredConstraint("UNIQUE", (column.this.name,)))
                if strip:
                    constraint.pop()
            elif strip and isinstance(kind, exp.Reference):
                constraint.pop()
        if needs_not_null:
            _make_column_not_null(column)

    return constraints


def _table_constraints(nodes: Sequence[Expr]) -> tuple[list[DeclaredConstraint], bool]:
    """Extract table-level PRIMARY KEY / UNIQUE constraints from schema or ALTER ADD nodes."""
    constraints: list[DeclaredConstraint] = []
    foreign_key = False
    for node in nodes:
        name = ident_logical(node.this) if isinstance(node, exp.Constraint) else None
        for constraint in node.expressions if isinstance(node, exp.Constraint) else [node]:
            if isinstance(constraint, exp.PrimaryKey):
                cols = tuple(c.name if isinstance(c, exp.Identifier) else c.sql() for c in constraint.expressions)
                constraints.append(DeclaredConstraint("PRIMARY KEY", cols, name))
            elif isinstance(constraint, exp.UniqueColumnConstraint):
                raw = constraint.this.expressions if isinstance(constraint.this, exp.Schema) else [constraint.this]
                cols = tuple(c.name if isinstance(c, exp.Identifier) else c.sql() for c in raw)
                constraints.append(DeclaredConstraint("UNIQUE", cols, name))
            elif isinstance(constraint, exp.ForeignKey):
                foreign_key = True
    return constraints, foreign_key


def _name_hybrid_indexes(constraints: Sequence[DeclaredConstraint], table: str) -> list[DeclaredConstraint]:
    """Name a hybrid table's keys after the indexes Snowflake creates for them.

    A unique key keeps a name given with CONSTRAINT, but the primary key's index ignores it. Names are fixed at
    creation, so they keep the old table name after ALTER TABLE ... RENAME TO, as in Snowflake.
    """
    return [
        c._replace(name=f"SYS_INDEX_{table}_PRIMARY")
        if c.constraint_type == "PRIMARY KEY"
        else c
        if c.name
        else c._replace(name=f"SYS_INDEX_{table}_UNIQUE_{'_'.join(c.columns)}")
        for c in constraints
    ]


def _make_column_not_null(column: exp.ColumnDef) -> None:
    """Keep NOT NULL on a column that a primary key makes non-nullable."""
    kept = [
        c
        for c in column.args.get("constraints") or []
        if not (isinstance(c.args.get("kind"), exp.NotNullColumnConstraint) and c.args["kind"].args.get("allow_null"))
    ]
    if not any(isinstance(c.args.get("kind"), exp.NotNullColumnConstraint) for c in kept):
        kept.append(exp.ColumnConstraint(kind=exp.NotNullColumnConstraint()))
    column.set("constraints", kept)


def _column_name(node: Expr | None) -> str | None:
    """The name of a column in an ALTER action, in the form the catalog records."""
    return ident_logical(node.this if isinstance(node, exp.Column) else node)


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
        col_table = ident_logical(col.args.get("table"))
        if col_table != logical_table:
            continue
        col_db = ident_logical(col.args.get("db"))
        col_catalog = ident_logical(col.args.get("catalog"))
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
