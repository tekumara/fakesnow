import sqlglot
from sqlglot import Expr, exp

from fakesnow import checks

# Implements snowflake's MERGE INTO functionality in duckdb (https://docs.snowflake.com/en/sql-reference/sql/merge).


def merge(merge_expr: Expr) -> list[Expr]:
    if not isinstance(merge_expr, exp.Merge):
        return [merge_expr]

    source = merge_expr.args["using"]
    assert isinstance(source, Expr)
    # An alias takes precedence over the table name. Subqueries and VALUES
    # sources carry their name in an alias as well.
    alias = source.args.get("alias")
    source_id = alias.this if isinstance(alias, exp.TableAlias) else source.this
    assert isinstance(source_id, exp.Identifier)

    return [_create_merge_candidates(merge_expr, source_id), *_mutations(merge_expr, source_id), _counts(merge_expr)]


def _create_merge_candidates(merge_expr: exp.Merge, source_id: exp.Identifier) -> Expr:
    """
    Given a merge statement, produce a temporary table that joins together the target and source tables.
    The merge_op column identifies which merge clause applies to the row.
    """
    target_tbl = merge_expr.this

    source = merge_expr.args.get("using")
    assert isinstance(source, Expr)
    join_expr = merge_expr.args.get("on")
    assert isinstance(join_expr, Expr)

    case_when_clauses: list[str] = []
    values: set[str] = set()

    # extract keys that reference the source table from the join expression
    # so they can be used by the mutation statements for joining
    # will include the source table identifier
    values.update(
        map(
            str,
            {
                c
                for c in join_expr.find_all(exp.Column)
                if (table := c.args.get("table"))
                and isinstance(table, exp.Identifier)
                and checks.equal(table, source_id)
            },
        )
    )

    # Iterate through the WHEN clauses to build up the CASE WHEN clauses
    for w_idx, w in enumerate(merge_expr.args["whens"]):
        assert isinstance(w, exp.When), f"Expected When expression, got {w}"

        predicate = join_expr.copy()
        matched = w.args.get("matched")
        then = w.args.get("then")
        condition = w.args.get("condition")

        if matched:
            # matchedClause see https://docs.snowflake.com/en/sql-reference/sql/merge#matchedclause-for-updates-or-deletes
            if condition:
                # Combine the top level ON expression with the AND condition
                # from this specific WHEN into a subquery, we use to target rows.
                # Eg. MERGE INTO t1 USING t2 ON t1.t1Key = t2.t2Key
                #       WHEN MATCHED AND t2.marked = 1 THEN DELETE
                predicate = exp.And(this=predicate, expression=condition)

            if isinstance(then, exp.Update):
                case_when_clauses.append(f"WHEN {predicate} THEN {w_idx}")
                values.update([str(c.expression) for c in then.expressions if isinstance(c.expression, exp.Column)])
            elif isinstance(then, exp.Var) and then.name.upper() == "DELETE":
                case_when_clauses.append(f"WHEN {predicate} THEN {w_idx}")
            else:
                raise AssertionError(f"Expected 'Update' or 'Delete', got {then}")
        else:
            # notMatchedClause see https://docs.snowflake.com/en/sql-reference/sql/merge#notmatchedclause-for-inserts
            assert isinstance(then, exp.Insert), f"Expected 'Insert', got {then}"
            insert_values = then.expression.expressions
            values.update([str(_qualify_with_source(c, source_id)) for c in insert_values if isinstance(c, exp.Column)])
            predicate = f"AND {condition}" if condition else ""
            case_when_clauses.append(
                f"WHEN {target_tbl.alias or target_tbl.name}.rowid is NULL {predicate} THEN {w_idx}"
            )

    sql = f"""
    CREATE OR REPLACE TEMPORARY TABLE merge_candidates AS
    SELECT
        {", ".join(sorted(values))},
        CASE
            {" ".join(case_when_clauses)}
            ELSE NULL
        END AS MERGE_OP
    FROM {target_tbl}
    FULL OUTER JOIN {source} ON {join_expr.sql()}
    WHERE MERGE_OP IS NOT NULL
    """

    stmt = sqlglot.parse_one(sql)
    stmt.args["merge_internal"] = True
    return stmt


def _qualify_with_source(column: exp.Column, source_id: exp.Identifier) -> exp.Column:
    """
    A column without a table in the VALUES of an insert is the source's (an insert can only refer to the source
    relations, see https://docs.snowflake.com/en/sql-reference/sql/merge). Qualify it with the source, because
    merge_candidates joins the target and the source, and a bare name that is in both is ambiguous in duckdb. This is
    the form dbt generates, eg: INSERT ("ID") VALUES ("ID").
    """
    if column.args.get("table"):
        return column
    return exp.Column(this=column.this.copy(), table=source_id.copy())


def _mutations(merge_expr: exp.Merge, source_id: exp.Identifier) -> list[Expr]:
    """
    Given a merge statement, produce a list of delete, update and insert statements that use the
    merge_candidates and source table to update the target.
    """
    target_tbl = merge_expr.this
    source_tbl = source_id.sql()
    join_expr = merge_expr.args.get("on")

    statements: list[Expr] = []

    # Iterate through the WHEN clauses to generate delete/update/insert statements
    for w_idx, w in enumerate(merge_expr.args["whens"]):
        assert isinstance(w, exp.When), f"Expected When expression, got {w}"

        matched = w.args.get("matched")
        then = w.args.get("then")

        if matched:
            if isinstance(then, exp.Var) and then.name.upper() == "DELETE":
                delete_sql = f"""
                    DELETE FROM {target_tbl}
                    USING merge_candidates AS {source_tbl}
                    WHERE {join_expr}
                    AND {source_tbl}.merge_op = {w_idx}
                """
                stmt = sqlglot.parse_one(delete_sql)
                stmt.args["merge_internal"] = True
                statements.append(stmt)
            elif isinstance(then, exp.Update):
                # when the update statement has a table alias, duckdb doesn't support the alias in the set
                # column name, so we use e.this.this to get just the column name without its table prefix
                set_clauses = ", ".join(
                    [f"{e.this.this} = {e.expression.sql()}" for e in then.args.get("expressions", [])]
                )
                update_sql = f"""
                    UPDATE {target_tbl}
                    SET {set_clauses}
                    FROM merge_candidates AS {source_tbl}
                    WHERE {join_expr}
                    AND {source_tbl}.merge_op = {w_idx}
                """
                stmt = sqlglot.parse_one(update_sql)
                stmt.args["merge_internal"] = True
                statements.append(stmt)
            else:
                raise AssertionError(f"Expected 'Update' or 'Delete', got {then}")
        else:
            assert isinstance(then, exp.Insert), f"Expected 'Insert', got {then}"
            cols = [str(c) for c in then.this.expressions] if then.this else []
            columns = f"({', '.join(cols)})" if cols else ""
            values = ", ".join(map(str, then.expression.expressions))
            insert_sql = f"""
                INSERT INTO {target_tbl} {columns}
                SELECT {values}
                FROM merge_candidates AS {source_tbl}
                WHERE {source_tbl}.merge_op = {w_idx}
            """
            stmt = sqlglot.parse_one(insert_sql)
            stmt.args["merge_internal"] = True
            statements.append(stmt)

    return statements


def operations(merge_expr: exp.Merge) -> dict[str, list[int]]:
    """The WHEN clause indices of a merge statement, by the operation they perform.

    Only operations the statement performs have indices, eg: a merge that never deletes has an
    empty list for "deleted". The order determines the order of the result columns, which is
    what snowflake returns.
    """

    ops: dict[str, list[int]] = {"inserted": [], "updated": [], "deleted": []}

    for w_idx, w in enumerate(merge_expr.args["whens"]):
        assert isinstance(w, exp.When), f"Expected When expression, got {w}"

        matched = w.args.get("matched")
        then = w.args.get("then")

        if matched:
            if isinstance(then, exp.Update):
                ops["updated"].append(w_idx)
            elif isinstance(then, exp.Var) and then.name.upper() == "DELETE":
                ops["deleted"].append(w_idx)
            else:
                raise AssertionError(f"Expected 'Update' or 'Delete', got {then}")
        else:
            assert isinstance(then, exp.Insert), f"Expected 'Insert', got {then}"
            ops["inserted"].append(w_idx)

    return ops


def _counts(merge_expr: exp.Merge) -> Expr:
    """
    Given a merge statement, derive the a SQL statement which produces the following columns using the merge_candidates
    table:

    - "number of rows inserted"
    - "number of rows updated"
    - "number of rows deleted"

    Only columns relevant to the merge operation are included, eg: if no rows are deleted, the "number of rows deleted"
    column is not included.
    """

    ops = operations(merge_expr)

    # COALESCE because duckdb's COUNT_IF returns NULL for an empty merge_candidates table,
    # whereas snowflake always returns integer counts
    count_statements = [
        f"""COALESCE(COUNT_IF(merge_op in ({",".join(map(str, indices))})), 0) as \"number of rows {op}\""""
        for op, indices in ops.items()
        if indices
    ]
    sql = f"""
    SELECT {", ".join(count_statements)}
    FROM merge_candidates
    """

    counts = sqlglot.parse_one(sql)
    # marks the statement that produces the merge result, so the cursor can report the rows
    # affected across all the operations rather than the single row of counts
    counts.set("merge_counts", True)
    counts.args["merge_internal"] = True
    return counts
