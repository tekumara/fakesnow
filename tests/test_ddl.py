import pytest
import snowflake.connector
import snowflake.connector.cursor
import snowflake.connector.errors
import sqlglot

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


def test_alter_table_rename_across_schemas(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create schema target_schema")
    dcur.execute("use schema schema1")
    dcur.execute("create table t_src (id int not null, name varchar(20)) comment = 'moved table'")
    dcur.execute("insert into t_src values (1, 'alice')")

    dcur.execute("alter table schema1.t_src rename to target_schema.t_dst")

    assert dcur.execute("select id, name from target_schema.t_dst").fetchall() == [{"ID": 1, "NAME": "alice"}]
    dcur.execute("show tables like 't_dst' in schema target_schema")
    assert dcur.fetchall()[0]["comment"] == "moved table"
    dcur.execute("describe table target_schema.t_dst")
    assert [(r["name"], r["type"], r["null?"]) for r in dcur.fetchall()] == [
        ("ID", "NUMBER(38,0)", "N"),
        ("NAME", "VARCHAR(20)", "Y"),
    ]
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute("select * from schema1.t_src")
    assert excinfo.value.errno == 2003


def test_alter_table_rename_across_schemas_missing_target_schema(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute("create table t_src (id int)")
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("alter table t_src rename to no_such_schema.t_dst")
    assert excinfo.value.errno == 2003


def test_alter_table_rename_across_schemas_target_exists(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create schema target_schema")
    cur.execute("create table schema1.t_src (id int)")
    cur.execute("create table target_schema.t_dst (id int)")
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("alter table schema1.t_src rename to target_schema.t_dst")
    assert excinfo.value.errno == 2002


def test_alter_schema_rename(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create schema s_old")
    cur.execute("create table s_old.items (id int)")
    cur.execute("insert into s_old.items values (42)")
    cur.execute("create view s_old.items_view as select id from s_old.items")
    cur.execute("use schema schema1")

    cur.execute("alter schema s_old rename to s_new")

    assert cur.execute("select id from s_new.items").fetchall() == [(42,)]
    assert cur.execute("select id from s_new.items_view").fetchall() == [(42,)]
    assert cur.execute("select current_schema()").fetchall() == [("SCHEMA1",)]
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("select * from s_old.items")
    assert excinfo.value.errno == 2003


def test_alter_schema_rename_updates_current_schema(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create schema s_active")
    cur.execute("create table items (id int)")
    cur.execute("insert into items values (7)")

    cur.execute("alter schema s_active rename to s_renamed")

    assert cur.execute("select current_schema()").fetchall() == [("S_RENAMED",)]
    assert cur.execute("select id from items").fetchall() == [(7,)]


def test_alter_schema_rename_missing_schema(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("alter schema no_such_schema rename to s_new")
    assert excinfo.value.errno == 2003

    cur.execute("alter schema if exists no_such_schema rename to s_new")


def test_alter_schema_rename_target_exists(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create schema s_one")
    cur.execute("create schema s_two")
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("alter schema s_one rename to s_two")
    assert excinfo.value.errno == 2002
