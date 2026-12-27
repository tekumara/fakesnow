import sqlglot
from sqlglot import exp

from fakesnow.lowering import alter_table_add_multiple_columns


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


def test_alter_table_add_multiple_columns_copies_subtrees() -> None:
    original = sqlglot.parse_one("alter table tab1 add column col1 varchar(20), col2 varchar(30)", dialect="snowflake")
    result = alter_table_add_multiple_columns(original)

    assert len(result) == 2
    assert result[0].this is not result[1].this
    assert result[0].this is not original.this
    assert result[1].this is not original.this
    assert result[0].this.parent is result[0]
    assert result[1].this.parent is result[1]
    assert result[0].args["actions"][0] is not original.args["actions"][0]
    assert result[1].args["actions"][0] is not original.args["actions"][1]

    result[0].this.set("this", exp.Identifier(this="_mutated", quoted=False))
    assert result[1].sql() == "ALTER TABLE tab1 ADD COLUMN col2 VARCHAR(30)"
