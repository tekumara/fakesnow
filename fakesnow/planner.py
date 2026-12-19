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

from fakesnow.backend import decode_ident, encode_ident
from fakesnow.dialect import statement_type_of
from fakesnow.transforms.ddl import alter_table_add_multiple_columns, create_table_autoincrement
from fakesnow.transforms.file_format import CSV_DEFAULT_OPTIONS
from fakesnow.transforms.options import parse_options
from fakesnow.transforms.stage import parts_from_var
from fakesnow.transforms.transforms import insert_overwrite
from fakesnow.types import StatementType

Params = Sequence[Any] | dict[Any, Any] | None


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


@dataclass(frozen=True)
class TxPlan:
    action: Literal["begin", "commit", "rollback"]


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
    dropped_database: str | None = None
    dropped_schema: tuple[str, str] | None = None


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
    | SetVariablePlan
    | UnsetVariablePlan
    | CreateDatabasePlan
    | CreateStagePlan
    | CreateFileFormatPlan
    | CreateUserPlan
    | ListStagePlan
    | PutStagePlan
    | CopyIntoPlan
    | TxPlan
    | SqlPlan
)


class ParamBinder:
    """Immutable positional placeholder resolver (replaces mutating params.pop())."""

    def __init__(self, expression: Expr, params: Params) -> None:
        self._params = params
        self._positions: dict[int, int] = {
            id(ph): idx for idx, ph in enumerate(expression.find_all(exp.Placeholder, bfs=False))
        }
        self._consumed: set[int] = set()

    def consume(self, placeholder: exp.Placeholder) -> Any:  # noqa: ANN401
        if not isinstance(self._params, Sequence) or isinstance(self._params, (str, bytes)):
            raise AssertionError("params must be provided as a list or tuple to resolve qmarks")
        idx = self._positions[id(placeholder)]
        self._consumed.add(idx)
        return self._params[idx]

    def consume_single(self) -> Any:  # noqa: ANN401
        if not isinstance(self._params, Sequence) or isinstance(self._params, (str, bytes)) or len(self._params) != 1:
            raise NotImplementedError("PUT requires a single parameter for the stage name")
        self._consumed.add(0)
        return self._params[0]

    def remaining(self) -> list[Any] | dict[Any, Any] | None:
        if self._params is None:
            return None
        if isinstance(self._params, dict):
            return dict(self._params)
        return [v for i, v in enumerate(self._params) if i not in self._consumed]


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
    no_database = False
    no_schema = False

    for table in _relevant_tables(expression):
        missing_database, missing_schema = _missing_qualifiers(table)
        no_database |= missing_database
        no_schema |= missing_schema

    return no_database, no_schema


def _relevant_tables(expression: Expr) -> list[exp.Table]:
    tables = [
        source
        for scope in traverse_scope(expression)
        for source in scope.sources.values()
        if isinstance(source, exp.Table)
    ]

    this = expression.args.get("this")
    if isinstance(this, exp.Table):
        tables.append(this)
    elif isinstance(this, exp.Schema) and isinstance(this.this, exp.Table):
        tables.append(this.this)

    if isinstance(expression, exp.Drop):
        tables.extend(t for t in expression.args.get("tables") or [] if isinstance(t, exp.Table))

    if isinstance(scope := expression.args.get("scope"), exp.Table):
        tables.append(scope)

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
        kind_upper = parent_kind.name.upper()
        if kind_upper == "DATABASE":
            return False, False
        if kind_upper == "SCHEMA":
            return not node.args.get("db"), False
        return False, False

    if node.parent.key == "show":
        return False, False

    return not node.args.get("catalog"), not node.args.get("db")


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


def _ident_logical(node: Expr | None) -> str | None:
    if not isinstance(node, exp.Identifier):
        return None
    return node.this if node.quoted else node.this.upper()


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

        if val.startswith('"') and val.endswith('"'):
            return exp.Table(this=exp.Identifier(this=val[1:-1], quoted=True))

        parts = [(p[1:-1], True) if p.startswith('"') and p.endswith('"') else (p, False) for p in val.split(".")]
        if len(parts) == 1:
            return exp.Table(this=exp.Identifier(this=parts[0][0], quoted=parts[0][1]))
        if len(parts) == 2:
            return exp.Table(
                this=exp.Identifier(this=parts[1][0], quoted=parts[1][1]),
                db=exp.Identifier(this=parts[0][0], quoted=parts[0][1]),
            )
        if len(parts) == 3:
            return exp.Table(
                this=exp.Identifier(this=parts[2][0], quoted=parts[2][1]),
                db=exp.Identifier(this=parts[1][0], quoted=parts[1][1]),
                catalog=exp.Identifier(this=parts[0][0], quoted=parts[0][1]),
            )
        return exp.Table(this=exp.Identifier(this=val, quoted=False))

    return expression.transform(_transform, copy=False)


def _is_set_variable(expression: Expr) -> bool:
    if isinstance(expression, exp.Set) and not expression.args.get("unset"):
        set_expressions = expression.args.get("expressions")
        return bool(set_expressions and isinstance(set_expressions[0], exp.SetItem))
    return False


def _is_unset_variable(expression: Expr) -> bool:
    if isinstance(expression, exp.Alias):
        this_expr = expression.this.args.get("this")
        return isinstance(this_expr, Expr) and this_expr.this == "UNSET"
    return False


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


def _strip_alter_column_comments(expression: Expr) -> tuple[Expr | None, bool]:
    """Strip unsupported ALTER COLUMN COMMENT actions; return (None, True) if nothing remains."""
    if isinstance(expression, exp.Alter) and (actions := expression.args.get("actions")):
        new_actions = [a for a in actions if not (isinstance(a, exp.AlterColumn) and a.args.get("comment"))]
        if len(new_actions) < len(actions):
            if not new_actions:
                return None, True
            expression.set("actions", new_actions)
            return expression, True
    return expression, False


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
    raise NotImplementedError(expression.sql(dialect="snowflake"))


def _plan_use(expression: exp.Use) -> Plan:
    kind = expression.args.get("kind")
    if not (isinstance(kind, exp.Var) and kind.name):
        return NopPlan(statement_type=StatementType.USE)
    kind_upper = kind.name.upper()
    if kind_upper not in {"DATABASE", "SCHEMA"}:
        return NopPlan(statement_type=StatementType.USE)

    assert expression.this, f"No identifier for USE expression {expression}"
    if kind_upper == "DATABASE":
        ident = expression.this.this
        assert isinstance(ident, exp.Identifier)
        return UseDatabasePlan(database=ident.this if ident.quoted else ident.this.upper())

    db_ident = expression.this.args.get("db")
    explicit_db = _ident_logical(db_ident) if db_ident is not None else None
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


def _plan_create_stage(
    expression: exp.Create, current_database: str | None, current_schema: str | None
) -> CreateStagePlan:
    table = expression.find(exp.Table)
    assert table is not None
    ident = table.this
    if not isinstance(ident, exp.Identifier):
        raise snowflake.connector.errors.ProgrammingError(
            msg=f"SQL compilation error:\nInvalid identifier type {ident.__class__.__name__} for stage name.",
            errno=1003,
            sqlstate="42000",
        )

    catalog = _ident_logical(table.args.get("catalog")) or current_database
    schema = _ident_logical(table.args.get("db")) or current_schema
    stage_name = _ident_logical(ident)
    assert catalog and schema and stage_name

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
    table = expression.find(exp.Table)
    assert table is not None
    ident = table.this
    if not isinstance(ident, exp.Identifier):
        raise snowflake.connector.errors.ProgrammingError(
            msg=f"SQL compilation error:\nInvalid identifier type {ident.__class__.__name__} for file format name.",
            errno=1003,
            sqlstate="42000",
        )

    catalog = _ident_logical(table.args.get("catalog")) or current_database
    schema = _ident_logical(table.args.get("db")) or current_schema
    format_name = _ident_logical(ident)
    assert catalog and schema and format_name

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
    catalog, schema, stage_name = parts_from_var(
        argument[1:],
        current_database=encode_ident(current_database) if current_database else None,
        current_schema=encode_ident(current_schema) if current_schema else None,
    )
    return ListStagePlan(database=catalog, schema=schema, stage_name=stage_name)


def _plan_put_stage(
    expression: exp.Put,
    current_database: str | None,
    current_schema: str | None,
    binder: ParamBinder,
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
        this = binder.consume_single()
    if not this.startswith("@"):
        raise snowflake.connector.errors.ProgrammingError(
            msg=f"SQL compilation error:\n{this} does not start with @",
            errno=1003,
            sqlstate="42000",
        )
    var, _, path = this[1:].partition("/")
    catalog, schema, stage_name = parts_from_var(
        var,
        current_database=encode_ident(current_database) if current_database else None,
        current_schema=encode_ident(current_schema) if current_schema else None,
    )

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
    """Lower Snowflake MERGE to DuckDB 2.0 native MERGE ... RETURNING merge_action."""
    ops = merge_operations(expression)
    for when in expression.args["whens"]:
        if isinstance(then := when.args.get("then"), exp.Update):
            # DuckDB rejects table-qualified column names on the LHS of UPDATE SET.
            for eq in then.expressions:
                if isinstance(eq, exp.EQ) and isinstance(eq.this, exp.Column):
                    eq.this.set("table", None)
    expression.set("returning", exp.Returning(expressions=[exp.var("merge_action")]))
    return expression, ops


def _extract_random_seed(expression: Expr) -> str | None:
    """Extract and clear seed from Snowflake RANDOM(seed) in a SELECT."""
    if (
        isinstance(expression, exp.Select)
        and (rand := expression.find(exp.Rand))
        and rand.this
        and isinstance(rand.this, exp.Literal)
    ):
        return f"{rand.this}/2147483647-0.5"
    return None


def _build_sql_step(
    statement: Expr,
    *,
    current_database: str | None,
    current_schema: str | None,
    has_stripped_col_comments: bool = False,
) -> SqlStep:
    cmd = _key_command(statement)
    is_ddl = isinstance(statement, (exp.Alter, exp.Comment, exp.Create, exp.Drop, exp.TruncateTable)) or (
        has_stripped_col_comments
    )
    is_dml = isinstance(statement, (exp.Insert, exp.Update, exp.Delete, exp.Merge))
    seed = _extract_random_seed(statement)

    if isinstance(statement, exp.Merge):
        statement, ops = _prepare_native_merge(statement)
        return SqlStep(
            expression=statement,
            is_dml=True,
            result_kind="merge",
            merge_ops=ops,
        )

    if isinstance(statement, exp.Insert):
        return SqlStep(expression=statement, is_dml=True, result_kind="insert", seed=seed)
    if isinstance(statement, exp.Update):
        return SqlStep(expression=statement, is_dml=True, result_kind="update", seed=seed)
    if isinstance(statement, exp.Delete):
        return SqlStep(expression=statement, is_dml=True, result_kind="delete", seed=seed)
    if isinstance(statement, exp.TruncateTable):
        return SqlStep(expression=statement, is_ddl=True, result_kind="status")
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
            is_ddl=False,
            result_kind="status",
            status_message=f"Secret {secret_name} successfully created.",
        )

    if eid := statement.find(exp.Identifier, bfs=False):
        ident = _ident_logical(eid) or decode_ident(eid.name)
        if cmd == "CREATE SCHEMA":
            table = statement.find(exp.Table)
            assert table and table.db
            db = _ident_logical(table.args.get("catalog")) or current_database
            schema = _ident_logical(table.args.get("db"))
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
        if cmd == "CREATE TABLE":
            table = statement.find(exp.Table)
            tname = (_ident_logical(table.this) if table else None) or ident
            return SqlStep(
                expression=statement,
                is_ddl=True,
                result_kind="status",
                status_message=f"Table {tname} successfully created.",
            )
        if cmd == "CREATE VIEW":
            table = statement.find(exp.Table)
            vname = (_ident_logical(table.this) if table else None) or ident
            return SqlStep(
                expression=statement,
                is_ddl=True,
                result_kind="status",
                status_message=f"View {vname} successfully created.",
            )
        if cmd.startswith("ALTER"):
            return SqlStep(expression=statement, is_ddl=True, result_kind="status")
        if cmd.startswith("DROP"):
            table = statement.find(exp.Table)
            dname = (_ident_logical(table.this) if table else None) or ident
            dropped_db: str | None = None
            dropped_schema: tuple[str, str] | None = None
            if cmd == "DROP DATABASE":
                dropped_db = dname
            elif cmd == "DROP SCHEMA" and table and table.db:
                db = _ident_logical(table.args.get("catalog")) or current_database
                sc = _ident_logical(table.args.get("db"))
                if db and sc:
                    dropped_schema = (db, sc)
                    dname = sc
            return SqlStep(
                expression=statement,
                is_ddl=True,
                result_kind="status",
                status_message=f"{dname} successfully dropped.",
                dropped_database=dropped_db,
                dropped_schema=dropped_schema,
            )

    return SqlStep(expression=statement, is_ddl=is_ddl, is_dml=is_dml, result_kind="rows", seed=seed)


def _explode_statements(expression: Expr) -> list[Expr]:
    auto_seq = create_table_autoincrement(expression)
    if len(auto_seq) > 1:
        return auto_seq
    alter_cols = alter_table_add_multiple_columns(expression)
    if len(alter_cols) > 1:
        return alter_cols
    overwrite = insert_overwrite(expression)
    if len(overwrite) > 1:
        return overwrite
    return [expression]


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
    if _is_set_variable(expression):
        set_expressions = expression.args.get("expressions")
        assert set_expressions
        eq = set_expressions[0].this
        name = eq.this.name.upper()
        rhs = substitute_variables(eq.args["expression"], variables)
        return SetVariablePlan(name=name, value=rhs)

    if _is_unset_variable(expression):
        alias = expression.args.get("alias")
        assert alias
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

    # 4. Validate unqualified table/schema references.
    check_db_and_schema(expression, database_set=database_set, schema_set=schema_set)

    # 5. Resolve IDENTIFIER(...) and capture remaining parameters.
    binder = ParamBinder(expression, params)
    expression = _resolve_dynamic_identifiers(expression, binder)

    # 6. Classify into closed typed Plan union.
    if (
        isinstance(expression, exp.Select)
        and (from_ := expression.args.get("from_"))
        and isinstance(from_.this, exp.TableFromRows)
        and isinstance(from_.this.this, exp.Anonymous)
        and from_.this.this.name.upper() == "RESULT_SCAN"
        and from_.this.this.expressions
        and isinstance(from_.this.this.expressions[0], exp.Literal)
    ):
        return ResultScanPlan(sfqid=from_.this.this.expressions[0].this)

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

    if isinstance(expression, exp.Create) and str(expression.args.get("kind") or "").upper() == "DATABASE":
        ident = expression.find(exp.Identifier)
        assert ident, f"No identifier in {expression.sql}"
        logical_db = _ident_logical(ident)
        assert logical_db is not None
        return CreateDatabasePlan(database=logical_db, if_not_exists=bool(expression.args.get("exists")))

    if isinstance(expression, exp.Create) and str(expression.args.get("kind") or "").upper() == "STAGE":
        return _plan_create_stage(expression, current_database, current_schema)

    if isinstance(expression, exp.Create) and str(expression.args.get("kind") or "").upper() == "FILE FORMAT":
        return _plan_create_file_format(expression, current_database, current_schema)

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
        return _plan_put_stage(expression, current_database, current_schema, binder)

    if isinstance(expression, exp.Copy):
        return CopyIntoPlan(expression=expression, params=binder.remaining())

    if _is_tag_nop(expression) or _is_cluster_nop(expression):
        return NopPlan(statement_type=StatementType.DDL, commits_tx=True)

    stripped_expr, had_col_comments = _strip_alter_column_comments(expression)
    if stripped_expr is None:
        return NopPlan(statement_type=StatementType.DDL, commits_tx=True)

    stmt_type = statement_type_of(stripped_expr)
    steps = tuple(
        _build_sql_step(
            stmt,
            current_database=current_database,
            current_schema=current_schema,
            has_stripped_col_comments=had_col_comments,
        )
        for stmt in _explode_statements(stripped_expr)
    )
    return SqlPlan(statement_type=stmt_type, steps=steps, params=binder.remaining())
