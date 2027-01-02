"""Statement classifier, validator, variable/parameter binder, and typed Plan builder."""

from __future__ import annotations

import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Literal
from urllib.request import url2pathname

import snowflake.connector.errors
import sqlglot
from sqlglot import Expr, exp
from sqlglot.optimizer.scope import traverse_scope

from fakesnow.backend import ident_logical
from fakesnow.catalog import CSV_DEFAULT_OPTIONS, is_show_statement, parts_from_var
from fakesnow.dialect import SNOWFLAKE_RESERVED_NAMES, parse_options, scope_tables, statement_type_of
from fakesnow.lowering import expand_statements
from fakesnow.params import ParamBinder, Params
from fakesnow.types import StatementType
from fakesnow.unload import unload_destination, unload_query

MAX_IDENTIFIER_LENGTH = 255


@dataclass(frozen=True)
class NopPlan:
    statement_type: StatementType = StatementType.UNKNOWN
    commits_tx: bool = False
    message: str = "Statement executed successfully."


@dataclass(frozen=True)
class ResultScanPlan:
    sfqid: str


@dataclass(frozen=True)
class UseDatabasePlan:
    database: str


@dataclass(frozen=True)
class UseSchemaPlan:
    database: str | None
    schema: str


@dataclass(frozen=True)
class SetAutocommitPlan:
    enabled: bool


@dataclass(frozen=True)
class SetTimeOutputFormatPlan:
    fmt: str | None


@dataclass(frozen=True)
class SetVariablePlan:
    name: str
    value: Expr


@dataclass(frozen=True)
class UnsetVariablePlan:
    name: str


@dataclass(frozen=True)
class CreateDatabasePlan:
    database: str
    if_not_exists: bool


@dataclass(frozen=True)
class CreateStagePlan:
    database: str
    schema: str
    name: str
    url: str
    is_temp: bool
    replace: bool
    if_not_exists: bool


@dataclass(frozen=True)
class DropStagePlan:
    database: str
    schema: str
    name: str
    if_exists: bool


@dataclass(frozen=True)
class CreateFileFormatPlan:
    database: str
    schema: str
    name: str
    format_type: str
    options: dict[str, Any]
    comment: str
    replace: bool
    if_not_exists: bool


@dataclass(frozen=True)
class CreateUserPlan:
    name: str


@dataclass(frozen=True)
class ListStagePlan:
    database: str
    schema: str
    stage_name: str


@dataclass(frozen=True)
class PutStagePlan:
    database: str
    schema: str
    stage_name: str
    stage_path: str
    source: str
    auto_compress: bool


@dataclass(frozen=True)
class CopyIntoPlan:
    expression: exp.Copy
    params: list[Any] | dict[Any, Any] | None
    unload_step: SqlStep | None = None


@dataclass(frozen=True)
class TxPlan:
    action: Literal["begin", "commit", "rollback"]


@dataclass(frozen=True)
class ShowPlan:
    expression: Expr
    params: list[Any] | dict[Any, Any] | None = None


ResultKind = Literal["rows", "status", "insert", "update", "delete", "merge", "describe_table"]


@dataclass(frozen=True)
class SqlStep:
    expression: Expr
    is_ddl: bool = False
    is_dml: bool = False
    result_kind: ResultKind = "rows"
    status_message: str = "Statement executed successfully."
    merge_ops: tuple[str, ...] = ()
    seed: str | None = None
    switch_to_schema: tuple[str, str] | None = None
    dropped_schema: tuple[str, str] | None = None

    def seeded_sql(self, sql: str) -> str:
        return f"SELECT setseed({self.seed}); {sql}" if self.seed else sql


@dataclass(frozen=True)
class SqlPlan:
    statement_type: StatementType
    steps: tuple[SqlStep, ...]
    params: list[Any] | dict[Any, Any] | None


Plan = (
    NopPlan
    | ResultScanPlan
    | UseDatabasePlan
    | UseSchemaPlan
    | SetAutocommitPlan
    | SetTimeOutputFormatPlan
    | SetVariablePlan
    | UnsetVariablePlan
    | CreateDatabasePlan
    | CreateStagePlan
    | DropStagePlan
    | CreateFileFormatPlan
    | CreateUserPlan
    | ListStagePlan
    | PutStagePlan
    | CopyIntoPlan
    | TxPlan
    | ShowPlan
    | SqlPlan
)


def substitute_variables(expression: Expr, variables: dict[str, Expr]) -> Expr:
    """Replace $var Parameter nodes in an AST with their stored Expr values."""

    def _replace(node: Expr) -> Expr:
        if isinstance(node, exp.Parameter) and isinstance(node.this, exp.Var):
            name = node.this.name.upper()
            if name not in variables:
                raise snowflake.connector.errors.ProgrammingError(msg=f"Session variable '${name}' does not exist")
            return variables[name].copy()
        return node

    return expression.transform(_replace, copy=False)


def _key_command(expression: Expr) -> str:
    kind = expression.args.get("kind")
    if isinstance(kind, str):
        return f"{expression.key.upper()} {kind.upper()}"
    if isinstance(kind, exp.Var):
        return f"{expression.key.upper()} {kind.name.upper()}"
    if isinstance(expression, exp.Command) and isinstance(expression.this, str):
        return expression.this.upper()
    return expression.key.upper()


def is_unqualified_table_expression(expression: Expr) -> tuple[bool, bool]:
    """Check whether any real table reference is missing a database or schema qualifier."""
    if isinstance(expression, exp.Copy) and (destination := unload_destination(expression)):
        no_database, no_schema = is_unqualified_table_expression(unload_query(expression))
        qualifiers = destination.partition("/")[0].count(".")
        return no_database or qualifiers < 2, no_schema or qualifiers < 1

    no_database = False
    no_schema = False

    for table in _relevant_tables(expression):
        missing_database, missing_schema = _missing_qualifiers(table)
        no_database |= missing_database
        no_schema |= missing_schema

    return no_database, no_schema


def _relevant_tables(expression: Expr) -> list[exp.Table]:
    tables = [table for scope in traverse_scope(expression) for table in scope_tables(scope)]

    this = expression.args.get("this")
    if isinstance(this, exp.Table):
        tables.append(this)
    elif isinstance(this, exp.Schema) and isinstance(this.this, exp.Table):
        tables.append(this.this)

    if isinstance(expression, exp.Drop):
        tables.extend(t for t in expression.args.get("tables") or [] if isinstance(t, exp.Table))

    if isinstance(scope := expression.args.get("scope"), exp.Table):
        tables.append(scope)

    return tables


def _missing_qualifiers(node: exp.Table) -> tuple[bool, bool]:
    assert node.parent, f"No parent for table expression {node.sql()}"

    if node.parent.key == "join":
        return not node.args.get("catalog"), not node.args.get("db")

    if (parent_kind := node.parent.args.get("kind")) and isinstance(parent_kind, str):
        kind_upper = parent_kind.upper()
        if kind_upper == "DATABASE":
            return False, False
        if kind_upper == "SCHEMA":
            return not node.args.get("catalog"), False
        if kind_upper in {"TABLE", "VIEW", "STAGE", "TAG", "SEQUENCE", "FILE FORMAT"}:
            return not node.args.get("catalog"), not node.args.get("db")
        raise AssertionError(f"Unexpected parent kind: {parent_kind}")

    if (
        node.parent.key == "use"
        and (parent_kind := node.parent.args.get("kind"))
        and isinstance(parent_kind, exp.Var)
        and parent_kind.name
    ):
        if parent_kind.name.upper() == "SCHEMA":
            return not node.args.get("db"), False
        return False, False

    if node.parent.key == "show":
        return False, False

    return not node.args.get("catalog"), not node.args.get("db")


def check_identifier_lengths(expression: Expr) -> None:
    """Enforce Snowflake's 255-character limit on object names, CTEs, and column references.

    Snowflake allows >255-character names in column definitions (CREATE TABLE /
    ALTER TABLE ADD COLUMN) and non-CTE aliases, even though referencing those
    columns by name fails with errno 2068.
    """
    for ident in expression.find_all(exp.Identifier):
        name = ident.this
        if not isinstance(name, str) or len(name) <= MAX_IDENTIFIER_LENGTH:
            continue
        parent = ident.parent
        if (
            isinstance(parent, (exp.Table, exp.Column))
            or (isinstance(parent, exp.Join) and ident.arg_key == "using")
            or (isinstance(parent, exp.TableAlias) and isinstance(parent.parent, exp.CTE))
            or (isinstance(parent, exp.Schema) and isinstance(parent.parent, exp.Insert))
        ):
            display = name if ident.quoted else name.upper()
            raise snowflake.connector.errors.ProgrammingError(
                msg=f"SQL compilation error:\nObject name '{display}' exceeds maximum length limit of {MAX_IDENTIFIER_LENGTH} characters.",  # noqa: E501
                errno=2068,
                sqlstate="42601",
            )


def check_db_and_schema(expression: Expr, *, database_set: bool, schema_set: bool) -> None:
    """Validate that unqualified table/schema references have an active database/schema."""
    no_database, no_schema = is_unqualified_table_expression(expression)
    if no_database and not database_set:
        cmd = _key_command(expression)
        raise snowflake.connector.errors.ProgrammingError(
            msg=f"Cannot perform {cmd}. This session does not have a current database. Call 'USE DATABASE', or use a qualified name.",  # noqa: E501
            errno=90105,
            sqlstate="22000",
        )
    if no_schema and not schema_set:
        cmd = _key_command(expression)
        raise snowflake.connector.errors.ProgrammingError(
            msg=f"Cannot perform {cmd}. This session does not have a current schema. Call 'USE SCHEMA', or use a qualified name.",  # noqa: E501
            errno=90106,
            sqlstate="22000",
        )


def _resolve_dynamic_identifiers(expression: Expr, binder: ParamBinder) -> Expr:
    """Resolve Snowflake IDENTIFIER(...) table nodes before further planning."""

    def _transform(node: Expr) -> Expr:
        if not isinstance(node, exp.Table):
            return node
        if (
            isinstance(node.this, exp.Anonymous)
            and isinstance(node.this.this, str)
            and node.this.this.upper() == "IDENTIFIER"
        ):
            arg = node.this.expressions[0]
        elif isinstance(node.this, exp.DynamicIdentifier):
            arg = node.this.this
        else:
            return node

        if isinstance(arg, exp.Placeholder):
            val = str(binder.consume(arg))
        elif isinstance(arg, Expr):
            val = arg.name
        else:
            val = str(arg)

        is_single_quoted = val.startswith('"') and val.endswith('"')
        inner = val[1:-1] if is_single_quoted else val
        if (is_single_quoted or "." not in val) and len(inner) > MAX_IDENTIFIER_LENGTH:
            raise snowflake.connector.errors.ProgrammingError(
                msg=f"SQL compilation error:\ninvalid identifier ''{val}''",
                errno=904,
                sqlstate="42000",
            )
        if is_single_quoted:
            parts = [exp.Identifier(this=inner, quoted=True)]
        else:
            parts = []
            for p in val.split("."):
                if p.startswith('"') and p.endswith('"'):
                    parts.append(exp.Identifier(this=p[1:-1], quoted=True))
                elif p.lower() in SNOWFLAKE_RESERVED_NAMES:
                    # Quote reserved names so FakesnowDuckDB leaves only real SQL keywords unquoted;
                    # uppercase first because quoted lowercase identifiers are treated as case-sensitive.
                    parts.append(exp.Identifier(this=p.upper(), quoted=True))
                else:
                    parts.append(exp.Identifier(this=p, quoted=False))
            if len(parts) > 3:
                parts = [exp.Identifier(this=val, quoted=False)]

        if node.args.get("db") or node.args.get("catalog"):
            # outer qualifiers outside IDENTIFIER(...) were dropped
            node.meta["identifier"] = True
        # Update name parts in place so alias, joins, pivots, sample, etc. are preserved
        # and transform() still recurses into children (e.g. joined IDENTIFIER() tables).
        catalog, db, this = [None, None, *parts][-3:]
        node.set("this", this)
        node.set("db", db)
        node.set("catalog", catalog)
        return node

    return expression.transform(_transform, copy=False)


def _is_tag_nop(expression: Expr) -> bool:
    if (
        isinstance(expression, exp.Alter)
        and (actions := expression.args.get("actions"))
        and any(isinstance(a, exp.AlterSet) and a.args.get("tag") for a in actions)
    ):
        return True
    if (
        isinstance(expression, exp.Command)
        and isinstance(cexp := expression.args.get("expression"), str)
        and "SET TAG" in cexp.upper()
    ):
        return True
    return (
        isinstance(expression, (exp.Create, exp.Drop))
        and isinstance(kind := expression.args.get("kind"), str)
        and kind.upper() == "TAG"
    )


def _is_cluster_nop(expression: Expr) -> bool:
    if isinstance(expression, exp.Alter):
        actions = expression.actions
        if actions and len(actions) == 1:
            if isinstance(actions[0], (exp.Cluster, exp.ClusterProperty)):
                return True
            if (
                isinstance(actions[0], exp.Command)
                and isinstance(actions[0].this, str)
                and actions[0].this.upper() == "DROP"
                and isinstance(actions[0].expression, str)
                and "CLUSTERING" in actions[0].expression.upper()
            ):
                return True
    return (
        isinstance(expression, exp.Command)
        and isinstance(expression.this, str)
        and expression.this.upper() == "ALTER"
        and isinstance(text := expression.expression, str)
        and ("RESUME RECLUSTER" in text.upper() or "SUSPEND RECLUSTER" in text.upper())
    )


def _strip_alter_column_comments(expression: Expr) -> Expr | None:
    """Strip unsupported ALTER COLUMN COMMENT actions; return None if nothing remains."""
    if isinstance(expression, exp.Alter) and (actions := expression.args.get("actions")):
        new_actions = [a for a in actions if not (isinstance(a, exp.AlterColumn) and a.args.get("comment"))]
        if len(new_actions) < len(actions):
            if not new_actions:
                return None
            expression.set("actions", new_actions)
    return expression


def _plan_alter_session(expression: exp.Alter) -> Plan:
    alter_session = expression.find(exp.AlterSession)
    if alter_session is not None:
        items = alter_session.args.get("expressions") or []
        if items and isinstance(items[0], exp.SetItem):
            action = items[0].this
            name_expr = action.this if isinstance(action, exp.EQ) else action
            rhs = action.expression if isinstance(action, exp.EQ) else None
            if isinstance(name_expr, (exp.Identifier, exp.Var)):
                name = name_expr.name.upper()
                if name == "QUOTED_IDENTIFIERS_IGNORE_CASE" and (
                    bool(alter_session.args.get("unset")) or (isinstance(rhs, exp.Boolean) and rhs.this is False)
                ):
                    return NopPlan(statement_type=StatementType.DDL)
                if name == "AUTOCOMMIT" and isinstance(rhs, exp.Boolean):
                    return SetAutocommitPlan(enabled=rhs.this)
                if name == "TIME_OUTPUT_FORMAT":
                    if alter_session.args.get("unset"):
                        return SetTimeOutputFormatPlan(fmt=None)
                    if isinstance(rhs, exp.Literal) and rhs.is_string:
                        return SetTimeOutputFormatPlan(fmt=rhs.this)
    raise NotImplementedError(expression.sql(dialect="snowflake"))


def _plan_use(expression: exp.Use) -> Plan:
    kind = expression.args.get("kind")
    kind_upper = kind.name.upper() if isinstance(kind, exp.Var) and kind.name else ""
    if kind_upper not in {"DATABASE", "SCHEMA"}:
        return NopPlan(statement_type=StatementType.USE)

    assert expression.this, f"No identifier for USE expression {expression}"
    if kind_upper == "DATABASE":
        ident = expression.this.this
        assert isinstance(ident, exp.Identifier)
        return UseDatabasePlan(database=ident.this if ident.quoted else ident.this.upper())

    explicit_db = ident_logical(expression.this.args.get("db"))
    schema_ident = expression.this.this
    assert isinstance(schema_ident, exp.Identifier)
    if not schema_ident.quoted and schema_ident.this.upper() == "MAIN":
        raise snowflake.connector.errors.ProgrammingError(
            msg="SQL compilation error:\nObject does not exist, or operation cannot be performed.",
            errno=2043,
            sqlstate="02000",
        )
    logical_schema = schema_ident.this if schema_ident.quoted else schema_ident.this.upper()
    return UseSchemaPlan(database=explicit_db, schema=logical_schema)


def _resolve_object_target(
    expression: exp.Create | exp.Drop, current_database: str | None, current_schema: str | None, label: str
) -> tuple[str, str, str]:
    table = expression.find(exp.Table)
    assert table is not None
    ident = table.this
    if not isinstance(ident, exp.Identifier):
        raise snowflake.connector.errors.ProgrammingError(
            msg=f"SQL compilation error:\nInvalid identifier type {ident.__class__.__name__} for {label} name.",
            errno=1003,
            sqlstate="42000",
        )
    catalog = ident_logical(table.args.get("catalog")) or current_database
    schema = ident_logical(table.args.get("db")) or current_schema
    name = ident_logical(ident)
    assert catalog and schema and name
    return catalog, schema, name


def _plan_create_stage(
    expression: exp.Create, current_database: str | None, current_schema: str | None
) -> CreateStagePlan:
    catalog, schema, stage_name = _resolve_object_target(expression, current_database, current_schema, "stage")

    is_temp = False
    url = ""
    for prop in expression.args.get("properties") or []:
        if isinstance(prop, exp.TemporaryProperty):
            is_temp = True
        elif (
            isinstance(prop, exp.Property)
            and isinstance(prop.this, exp.Var)
            and isinstance(prop.this.this, str)
            and prop.this.this.upper() == "URL"
        ):
            value = prop.args.get("value")
            if isinstance(value, exp.Literal):
                url = value.this

    return CreateStagePlan(
        database=catalog,
        schema=schema,
        name=stage_name,
        url=url,
        is_temp=is_temp,
        replace=bool(expression.args.get("replace")),
        if_not_exists=bool(expression.args.get("exists")),
    )


def _plan_create_file_format(
    expression: exp.Create, current_database: str | None, current_schema: str | None
) -> CreateFileFormatPlan:
    catalog, schema, format_name = _resolve_object_target(expression, current_database, current_schema, "file format")

    options = parse_options(expression.args.get("properties") or [])
    format_type = str(options.get("TYPE", "CSV")).upper()
    comment = str(options.pop("COMMENT", ""))
    defaults = CSV_DEFAULT_OPTIONS if format_type == "CSV" else {}
    merged_options = {"TYPE": format_type, **defaults, **options}

    return CreateFileFormatPlan(
        database=catalog,
        schema=schema,
        name=format_name,
        format_type=format_type,
        options=merged_options,
        comment=comment,
        replace=bool(expression.args.get("replace")),
        if_not_exists=bool(expression.args.get("exists")),
    )


def _plan_list_stage(
    expression: exp.ListStage, current_database: str | None, current_schema: str | None
) -> ListStagePlan:
    if expression.args.get("pattern") is not None:
        raise NotImplementedError("LIST with PATTERN")
    argument = expression.this.name
    if argument.startswith("'"):
        argument = sqlglot.parse_one(argument, read="snowflake").name
    if not argument.startswith("@"):
        raise snowflake.connector.errors.ProgrammingError(
            msg="SQL compilation error:\nsyntax error in LIST stage reference.", errno=1003, sqlstate="42000"
        )
    catalog, schema, stage_name = parts_from_var(argument[1:], current_database, current_schema)
    return ListStagePlan(database=catalog, schema=schema, stage_name=stage_name)


def _plan_put_stage(
    expression: exp.Put,
    current_database: str | None,
    current_schema: str | None,
    params: Params,
) -> PutStagePlan:
    assert isinstance(expression.this, exp.Literal), "PUT command requires a file path as a literal"
    source = expression.this.this
    if source[:7].lower() == "file://":
        source = source[7:]
    authority, separator, rest = source.partition("/")
    if authority.lower() == "localhost":
        source = separator + rest
    src_path = url2pathname(source)

    target = expression.args["target"]
    assert isinstance(target, exp.Var), f"{target} is not a exp.Var"
    this = target.text("this")
    if this == "?":
        if not isinstance(params, Sequence) or isinstance(params, (str, bytes)) or len(params) != 1:
            raise NotImplementedError("PUT requires a single parameter for the stage name")
        this = params[0]
    if not this.startswith("@"):
        raise snowflake.connector.errors.ProgrammingError(
            msg=f"SQL compilation error:\n{this} does not start with @",
            errno=1003,
            sqlstate="42000",
        )
    var, _, path = this[1:].partition("/")
    catalog, schema, stage_name = parts_from_var(var, current_database, current_schema)

    options = parse_options(expression.args.get("properties") or [])
    auto_compress = options.get("AUTO_COMPRESS", True)
    if not isinstance(auto_compress, bool):
        raise snowflake.connector.errors.ProgrammingError(
            msg="Invalid value specified for property 'AUTO_COMPRESS'",
            errno=1481,
            sqlstate="42601",
        )

    return PutStagePlan(
        database=catalog,
        schema=schema,
        stage_name=stage_name,
        stage_path=path,
        source=src_path,
        auto_compress=auto_compress,
    )


def merge_operations(merge_expr: exp.Merge) -> tuple[str, ...]:
    """Return the Snowflake MERGE result operation names in canonical order (inserted, updated, deleted)."""
    present: set[str] = set()
    for w in merge_expr.args["whens"]:
        assert isinstance(w, exp.When), f"Expected When expression, got {w}"
        matched = w.args.get("matched")
        then = w.args.get("then")
        if matched:
            if isinstance(then, exp.Update):
                present.add("updated")
            elif isinstance(then, exp.Var) and then.name.upper() == "DELETE":
                present.add("deleted")
            else:
                raise AssertionError(f"Expected 'Update' or 'Delete', got {then}")
        else:
            assert isinstance(then, exp.Insert), f"Expected 'Insert', got {then}"
            present.add("inserted")
    return tuple(op for op in ("inserted", "updated", "deleted") if op in present)


def _prepare_native_merge(expression: exp.Merge) -> tuple[exp.Merge, tuple[str, ...]]:
    """Lower Snowflake MERGE to DuckDB 2.0 native MERGE (with RETURNING merge_action for multi-op)."""
    ops = merge_operations(expression)
    for when in expression.args["whens"]:
        then = when.args.get("then")
        if isinstance(then, exp.Update):
            target_cols = [eq.this for eq in then.expressions if isinstance(eq, exp.EQ)]
        elif isinstance(then, exp.Insert) and isinstance(then.this, exp.Tuple):
            target_cols = then.this.expressions
        else:
            continue
        # Snowflake allows only 1-part table/alias qualifiers on MERGE target columns;
        # leave catalog/db qualifiers intact so DuckDB rejects them as errno 1003.
        for col in target_cols:
            if isinstance(col, exp.Column) and not col.args.get("catalog") and not col.args.get("db"):
                col.set("table", None)
    if len(ops) > 1:
        expression.set("returning", exp.Returning(expressions=[exp.var("merge_action")]))
    return expression, ops


_DML_RESULT_KINDS: dict[type[Expr], ResultKind] = {
    exp.Insert: "insert",
    exp.Update: "update",
    exp.Delete: "delete",
}


def _build_sql_step(statement: Expr, *, current_database: str | None) -> SqlStep:
    if isinstance(statement, exp.Merge):
        statement, ops = _prepare_native_merge(statement)
        return SqlStep(expression=statement, is_dml=True, result_kind="merge", merge_ops=ops)

    if dml_kind := _DML_RESULT_KINDS.get(type(statement)):
        return SqlStep(expression=statement, is_dml=True, result_kind=dml_kind)

    if isinstance(statement, exp.TruncateTable):
        return SqlStep(expression=statement, is_ddl=True, result_kind="status")

    cmd = _key_command(statement)
    if cmd in {"DESCRIBE TABLE", "DESCRIBE VIEW"}:
        return SqlStep(expression=statement, result_kind="describe_table")

    if (
        cmd == "CREATE"
        and isinstance(statement, exp.Command)
        and isinstance(statement.expression, str)
        and statement.expression.upper().startswith(" SECRET")
    ):
        match = re.search(r"SECRET\s+(\w+)\s*\(", statement.expression, re.IGNORECASE)
        secret_name = match[1].upper() if match else "UNKNOWN"
        return SqlStep(
            expression=statement,
            result_kind="status",
            status_message=f"Secret {secret_name} successfully created.",
        )

    if eid := statement.find(exp.Identifier, bfs=False):
        ident = ident_logical(eid) or eid.name
        table = statement.find(exp.Table)
        obj_name = (ident_logical(table.this) if table else None) or ident
        if cmd == "CREATE SCHEMA":
            assert table and table.db
            db = ident_logical(table.args.get("catalog")) or current_database
            schema = ident_logical(table.args.get("db"))
            assert db and schema
            return SqlStep(
                expression=statement,
                is_ddl=True,
                result_kind="status",
                status_message=f"Schema {schema} successfully created.",
                switch_to_schema=(db, schema),
            )
        if cmd == "CREATE SEQUENCE":
            return SqlStep(
                expression=statement,
                is_ddl=True,
                result_kind="status",
                status_message=f"Sequence {ident} successfully created.",
            )
        if cmd in {"CREATE TABLE", "CREATE VIEW"}:
            label = "Table" if cmd == "CREATE TABLE" else "View"
            return SqlStep(
                expression=statement,
                is_ddl=True,
                result_kind="status",
                status_message=f"{label} {obj_name} successfully created.",
            )
        if cmd.startswith("ALTER"):
            return SqlStep(expression=statement, is_ddl=True, result_kind="status")
        if cmd.startswith("DROP"):
            dropped_schema: tuple[str, str] | None = None
            if cmd == "DROP SCHEMA" and table and table.db:
                db = ident_logical(table.args.get("catalog")) or current_database
                sc = ident_logical(table.args.get("db"))
                if db and sc:
                    dropped_schema = (db, sc)
                    obj_name = sc
            return SqlStep(
                expression=statement,
                is_ddl=True,
                result_kind="status",
                status_message=f"{obj_name} successfully dropped.",
                dropped_schema=dropped_schema,
            )

    seed = (
        f"{rand.this}/2147483647-0.5"
        if isinstance(statement, exp.Select)
        and (rand := statement.find(exp.Rand))
        and isinstance(rand.this, exp.Literal)
        else None
    )
    is_ddl = isinstance(statement, (exp.Alter, exp.Comment, exp.Create, exp.Drop, exp.TruncateTable))
    return SqlStep(expression=statement, is_ddl=is_ddl, result_kind="rows", seed=seed)


def _plan_result_scan(expression: exp.Select) -> ResultScanPlan | None:
    from_ = expression.args.get("from_")
    if not (
        from_
        and isinstance(from_.this, exp.TableFromRows)
        and isinstance(from_.this.this, exp.Anonymous)
        and from_.this.this.name.upper() == "RESULT_SCAN"
        and len(from_.this.this.expressions) == 1
        and isinstance(lit := from_.this.this.expressions[0], exp.Literal)
        and lit.is_string
    ):
        return None
    is_plain = (
        len(expression.expressions) == 1
        and isinstance(star := expression.expressions[0], exp.Star)
        and not any(star.args.values())
        and all(not v for k, v in expression.args.items() if k not in ("expressions", "from_"))
        and all(not v for k, v in from_.this.args.items() if k not in ("this", "alias"))
    )
    if not is_plain:
        raise NotImplementedError(f"RESULT_SCAN query {expression.sql(dialect='snowflake')}")
    return ResultScanPlan(sfqid=lit.this)


def plan_statement(
    expression: Expr,
    *,
    current_database: str | None,
    current_schema: str | None,
    database_set: bool,
    schema_set: bool,
    variables: dict[str, Expr],
    params: Params,
) -> Plan:
    """Validate, bind variables/dynamic identifiers, and compile an AST into a typed Plan."""
    # 1. Session variable commands (handled before $var substitution on LHS / UNSET).
    if (
        isinstance(expression, exp.Set)
        and not expression.args.get("unset")
        and (set_expressions := expression.args.get("expressions"))
        and isinstance(set_expressions[0], exp.SetItem)
    ):
        eq = set_expressions[0].this
        return SetVariablePlan(
            name=eq.this.name.upper(),
            value=substitute_variables(eq.args["expression"], variables),
        )

    if (
        isinstance(expression, exp.Alias)
        and isinstance(this_expr := expression.this.args.get("this"), Expr)
        and this_expr.this == "UNSET"
        and (alias := expression.args.get("alias"))
    ):
        return UnsetVariablePlan(name=alias.this.upper())

    # 2. Reject DuckDB CREATE MACRO syntax.
    if (
        isinstance(expression, exp.Command)
        and isinstance(expression.this, str)
        and expression.this.upper() == "CREATE"
        and isinstance(expression.expression, str)
        and re.search(r"\bMACRO\b", expression.expression, re.IGNORECASE)
    ):
        raise snowflake.connector.errors.ProgrammingError(
            msg="SQL compilation error:\nsyntax error line 1 at position 0 unexpected 'AS'.",
            errno=1003,
            sqlstate="42000",
        )

    # 3. Substitute $var parameters in AST.
    expression = substitute_variables(expression, variables)

    # 4. Resolve IDENTIFIER(...) and capture remaining parameters before checking qualifiers.
    binder = ParamBinder(expression, params)
    expression = _resolve_dynamic_identifiers(expression, binder)
    remaining_params = binder.remaining()

    # 5. Validate unqualified table/schema references and identifier length limits.
    check_db_and_schema(expression, database_set=database_set, schema_set=schema_set)
    check_identifier_lengths(expression)

    # 6. Classify into closed typed Plan union.
    if isinstance(expression, exp.Select) and (result_scan := _plan_result_scan(expression)) is not None:
        return result_scan

    if isinstance(expression, exp.Use):
        return _plan_use(expression)

    if isinstance(expression, exp.Alter) and str(expression.args.get("kind") or "").upper() == "SESSION":
        return _plan_alter_session(expression)

    if isinstance(expression, exp.Transaction):
        return TxPlan(action="begin")
    if isinstance(expression, exp.Commit):
        return TxPlan(action="commit")
    if isinstance(expression, exp.Rollback):
        return TxPlan(action="rollback")

    if isinstance(expression, exp.Create):
        create_kind = str(expression.args.get("kind") or "").upper()
        if create_kind == "DATABASE":
            ident = expression.find(exp.Identifier)
            assert ident, f"No identifier in {expression.sql}"
            logical_db = ident_logical(ident)
            assert logical_db is not None
            return CreateDatabasePlan(database=logical_db, if_not_exists=bool(expression.args.get("exists")))
        if create_kind == "STAGE":
            return _plan_create_stage(expression, current_database, current_schema)
        if create_kind == "FILE FORMAT":
            return _plan_create_file_format(expression, current_database, current_schema)

    if isinstance(expression, exp.Drop) and str(expression.args.get("kind") or "").upper() == "STAGE":
        catalog, schema, stage_name = _resolve_object_target(expression, current_database, current_schema, "stage")
        return DropStagePlan(
            database=catalog,
            schema=schema,
            name=stage_name,
            if_exists=bool(expression.args.get("exists")),
        )

    if (
        isinstance(expression, exp.Command)
        and isinstance(expression.this, str)
        and expression.this.upper() == "CREATE"
        and isinstance(expression.expression, str)
        and expression.expression.strip().upper().startswith("USER")
    ):
        _, name, *ignored = expression.expression.strip().split(" ")
        if ignored:
            raise NotImplementedError(f"`CREATE USER` with {ignored}")
        return CreateUserPlan(name=name)

    if isinstance(expression, exp.ListStage):
        return _plan_list_stage(expression, current_database, current_schema)

    if isinstance(expression, exp.Put):
        return _plan_put_stage(expression, current_database, current_schema, params)

    if isinstance(expression, exp.Copy):
        unload_step = None
        if unload_destination(expression):
            query = unload_query(expression)
            if any(func.name.upper() == "RESULT_SCAN" for func in query.find_all(exp.Anonymous)):
                raise NotImplementedError("RESULT_SCAN as a COPY INTO location source")
            unload_step = _build_sql_step(query, current_database=current_database)
        return CopyIntoPlan(expression=expression, params=remaining_params, unload_step=unload_step)

    if is_show_statement(expression):
        return ShowPlan(expression=expression, params=remaining_params)

    if _is_tag_nop(expression):
        return NopPlan(statement_type=StatementType.DDL, commits_tx=True)

    if _is_cluster_nop(expression):
        return NopPlan(statement_type=StatementType.DDL, commits_tx=False)

    stripped_expr = _strip_alter_column_comments(expression)
    if stripped_expr is None:
        return NopPlan(statement_type=StatementType.DDL, commits_tx=True)

    stmt_type = statement_type_of(stripped_expr)
    steps = tuple(_build_sql_step(stmt, current_database=current_database) for stmt in expand_statements(stripped_expr))
    return SqlPlan(statement_type=stmt_type, steps=steps, params=remaining_params)
