import sqlglot

from fakesnow.planner import NopPlan, SqlPlan, plan_statement
from fakesnow.transforms.ddl import alter_table_add_multiple_columns


def _plan(sql: str) -> object:
    return plan_statement(
        sqlglot.parse_one(sql, read="snowflake"),
        current_database="DB1",
        current_schema="SCHEMA1",
        database_set=True,
        schema_set=True,
        variables={},
        params=None,
    )


def test_alter_table_add_multiple_columns() -> None:
    sql = "alter table tab1 add column col1 int, col2 varchar(50), col3 boolean"
    result = alter_table_add_multiple_columns(sqlglot.parse_one(sql, dialect="snowflake"))

    assert len(result) == 3
    assert result[0].sql() == "ALTER TABLE tab1 ADD COLUMN col1 INT"
    assert result[1].sql() == "ALTER TABLE tab1 ADD COLUMN col2 VARCHAR(50)"
    assert result[2].sql() == "ALTER TABLE tab1 ADD COLUMN col3 BOOLEAN"

    sql_if_not_exists = "alter table tab1 add column if not exists col1 int, col2 varchar(50)"
    result_if_not_exists = alter_table_add_multiple_columns(sqlglot.parse_one(sql_if_not_exists, dialect="snowflake"))

    assert len(result_if_not_exists) == 2
    assert result_if_not_exists[0].sql() == "ALTER TABLE tab1 ADD COLUMN IF NOT EXISTS col1 INT"
    assert result_if_not_exists[1].sql() == "ALTER TABLE tab1 ADD COLUMN col2 VARCHAR(50)"


def test_alter_table_cluster_operations_plan_as_nop() -> None:
    for sql in (
        "alter table table1 cluster by (name)",
        "alter table table1 cluster by (name, id)",
        "alter table table1 drop clustering key",
        "alter table table1 resume recluster",
        "alter table table1 suspend recluster",
    ):
        plan = _plan(sql)
        assert isinstance(plan, NopPlan)
        assert plan.commits_tx

    assert isinstance(_plan("alter table table1 add column name varchar(20)"), SqlPlan)
