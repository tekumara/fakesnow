# ruff: noqa: E501

import datetime
from collections.abc import Iterator
from pathlib import Path
from typing import cast

import pytest
import pytz
import snowflake.connector
import snowflake.connector.cursor
import snowflake.connector.errors

import fakesnow
from tests.matchers import IsResultMetadata


def test_show_columns(dcur: snowflake.connector.cursor.SnowflakeCursor):
    dcur.execute("""create or replace table example (
            XBOOLEAN BOOLEAN, XINT INT, XFLOAT FLOAT, XDECIMAL DECIMAL(10,2),
            XVARCHAR VARCHAR, XVARCHAR20 VARCHAR(20),
            XDATE DATE, XTIME TIME, XTIMESTAMP TIMESTAMP_TZ, XTIMESTAMP_NTZ TIMESTAMP_NTZ,
            XBINARY BINARY, /* XARRAY ARRAY, XOBJECT OBJECT, */ XVARIANT VARIANT)
        """)
    dcur.execute("create view view1 as select xboolean from example")
    dcur.execute("create schema schema3")
    dcur.execute("create table schema3.table3 (x int)")
    dcur.execute("USE SCHEMA db1.schema1")

    common_fields = {
        "table_name": "EXAMPLE",
        "schema_name": "SCHEMA1",
        "null?": "true",
        "default": "",
        "kind": "COLUMN",
        "expression": "",
        "comment": "",
        "database_name": "DB1",
        "autoincrement": "",
        "schema_evolution_record": None,
    }

    # fmt: off
    example1_cols = [
        {**common_fields, "column_name": "XBOOLEAN", "data_type": '{"type":"BOOLEAN","nullable":true}'},
        {**common_fields, "column_name": "XINT", "data_type": '{"type":"FIXED","precision":38,"scale":0,"nullable":true}'},
        {**common_fields, "column_name": "XFLOAT", "data_type": '{"type":"REAL","nullable":true}'},
        {**common_fields, "column_name": "XDECIMAL", "data_type": '{"type":"FIXED","precision":10,"scale":2,"nullable":true}'},
        {**common_fields, "column_name": "XVARCHAR", "data_type": '{"type":"TEXT","length":16777216,"byteLength":67108864,"nullable":true,"fixed":false}'},
        {**common_fields, "column_name": "XVARCHAR20", "data_type": '{"type":"TEXT","length":20,"byteLength":80,"nullable":true,"fixed":false}'},
        {**common_fields, "column_name": "XDATE", "data_type": '{"type":"DATE","nullable":true}'},
        {**common_fields, "column_name": "XTIME", "data_type": '{"type":"TIME","precision":0,"scale":9,"nullable":true}'},
        {**common_fields, "column_name": "XTIMESTAMP", "data_type": '{"type":"TIMESTAMP_TZ","precision":0,"scale":9,"nullable":true}'},
        {**common_fields, "column_name": "XTIMESTAMP_NTZ", "data_type": '{"type":"TIMESTAMP_NTZ","precision":0,"scale":9,"nullable":true}'},
        {**common_fields, "column_name": "XBINARY", "data_type": '{"type":"BINARY","length":8388608,"byteLength":8388608,"nullable":true,"fixed":true}'},
        {**common_fields, "column_name": "XVARIANT", "data_type": '{"type":"VARIANT","nullable":true}'},
    ]
    # fmt: on

    view1_cols = [
        {
            "table_name": "VIEW1",
            "schema_name": "SCHEMA1",
            "column_name": "XBOOLEAN",
            "data_type": '{"type":"BOOLEAN","nullable":true}',
            "null?": "true",
            "default": "",
            "kind": "COLUMN",
            "expression": "",
            "comment": "",
            "database_name": "DB1",
            "autoincrement": "",
            "schema_evolution_record": None,
        }
    ]

    # fmt: off
    table3_cols = [
        {**common_fields, "table_name": "TABLE3", "schema_name": "SCHEMA3", "column_name": "X", "data_type": '{"type":"FIXED","precision":38,"scale":0,"nullable":true}'}
    ]
    # fmt: on

    # current database/schema
    dcur.execute("SHOW COLUMNS")
    assert dcur.fetchall() == example1_cols + view1_cols

    dcur.execute("SHOW COLUMNS IN example")
    assert dcur.fetchall() == example1_cols

    dcur.execute("SHOW COLUMNS IN SCHEMA db1.schema3")
    assert dcur.fetchall() == table3_cols

    dcur.execute("SHOW COLUMNS IN ACCOUNT")
    assert dcur.fetchall() == example1_cols + view1_cols + table3_cols

    assert [r.name for r in (dcur.description or ())] == [
        "table_name",
        "schema_name",
        "column_name",
        "data_type",
        "null?",
        "default",
        "kind",
        "expression",
        "comment",
        "database_name",
        "autoincrement",
        "schema_evolution_record",
    ]


def test_show_columns_not_null(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create table t_nullability (req int not null, opt varchar(10))")
    dcur.execute("show columns in table t_nullability")
    rows = {row["column_name"]: row for row in dcur.fetchall()}

    assert rows["REQ"]["null?"] == "NOT_NULL"
    assert rows["REQ"]["data_type"] == '{"type":"FIXED","precision":38,"scale":0,"nullable":false}'
    assert rows["OPT"]["null?"] == "true"
    assert rows["OPT"]["data_type"] == '{"type":"TEXT","length":10,"byteLength":40,"nullable":true,"fixed":false}'


def test_show_columns_temporal_scale(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute(
        "create table t_temporal "
        "(t0 time(0), ts3 timestamp_ntz(3), ltz3 timestamp_ltz(3), tz6 timestamp_tz(6), ts_default timestamp)"
    )
    dcur.execute("show columns in table t_temporal")
    rows = {row["column_name"]: row for row in dcur.fetchall()}

    assert rows["T0"]["data_type"] == '{"type":"TIME","precision":0,"scale":0,"nullable":true}'
    assert rows["TS3"]["data_type"] == '{"type":"TIMESTAMP_NTZ","precision":0,"scale":3,"nullable":true}'
    assert rows["LTZ3"]["data_type"] == '{"type":"TIMESTAMP_LTZ","precision":0,"scale":3,"nullable":true}'
    assert rows["TZ6"]["data_type"] == '{"type":"TIMESTAMP_TZ","precision":0,"scale":6,"nullable":true}'
    assert rows["TS_DEFAULT"]["data_type"] == '{"type":"TIMESTAMP_NTZ","precision":0,"scale":9,"nullable":true}'


def test_show_columns_binary_length(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create table t_bin (b18 binary(18), vb16 varbinary(16), b binary, vb varbinary)")
    dcur.execute("show columns in table t_bin")
    rows = {row["column_name"]: row for row in dcur.fetchall()}

    assert rows["B18"]["data_type"] == '{"type":"BINARY","length":18,"byteLength":18,"nullable":true,"fixed":true}'
    assert rows["VB16"]["data_type"] == '{"type":"BINARY","length":16,"byteLength":16,"nullable":true,"fixed":false}'
    assert (
        rows["B"]["data_type"] == '{"type":"BINARY","length":8388608,"byteLength":8388608,"nullable":true,"fixed":true}'
    )
    assert (
        rows["VB"]["data_type"]
        == '{"type":"BINARY","length":8388608,"byteLength":8388608,"nullable":true,"fixed":false}'
    )


def test_show_columns_binary_length_ctas(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute(
        "create table t_bin_ctas as "
        "select cast(X'6865' as binary(18)) as cb, "
        "cast(X'6865' as varbinary(16)) as cvb, "
        "cast(to_binary(cast('6865' as varchar(10))) as binary(18)) as nested"
    )
    dcur.execute("show columns in table t_bin_ctas")
    rows = {row["column_name"]: row for row in dcur.fetchall()}

    assert rows["CB"]["data_type"] == '{"type":"BINARY","length":18,"byteLength":18,"nullable":true,"fixed":true}'
    assert rows["CVB"]["data_type"] == '{"type":"BINARY","length":16,"byteLength":16,"nullable":true,"fixed":false}'
    assert rows["NESTED"]["data_type"] == '{"type":"BINARY","length":18,"byteLength":18,"nullable":true,"fixed":true}'


def test_show_columns_binary_length_like(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create table t_bin_src (b18 binary(18), vb16 varbinary(16))")
    dcur.execute("create table t_bin_dst like t_bin_src")
    dcur.execute("show columns in table t_bin_dst")
    rows = {row["column_name"]: row for row in dcur.fetchall()}

    assert rows["B18"]["data_type"] == '{"type":"BINARY","length":18,"byteLength":18,"nullable":true,"fixed":true}'
    assert rows["VB16"]["data_type"] == '{"type":"BINARY","length":16,"byteLength":16,"nullable":true,"fixed":false}'


def test_show_columns_binary_view_and_coalesce(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create table t_bin_vsrc (b18 binary(18), vb16 varbinary(16))")
    dcur.execute(
        "create view v_bin as "
        "select b18, vb16, coalesce(b18, vb16) as mixed, cast(b18 as varbinary(12)) as vb12 from t_bin_vsrc"
    )
    dcur.execute("show columns in view db1.schema1.v_bin")
    rows = {row["column_name"]: row for row in dcur.fetchall()}

    assert rows["B18"]["data_type"] == '{"type":"BINARY","length":18,"byteLength":18,"nullable":true,"fixed":true}'
    assert rows["VB16"]["data_type"] == '{"type":"BINARY","length":16,"byteLength":16,"nullable":true,"fixed":false}'
    assert rows["MIXED"]["data_type"] == '{"type":"BINARY","length":18,"byteLength":18,"nullable":true,"fixed":false}'
    assert rows["VB12"]["data_type"] == '{"type":"BINARY","length":12,"byteLength":12,"nullable":true,"fixed":false}'


def test_show_columns_binary_persists_across_db_path_reopen(tmp_path: Path):
    db_dir = tmp_path / "persisted_bin"
    db_dir.mkdir()
    with (
        fakesnow.patch(db_path=db_dir),
        snowflake.connector.connect(database="db1", schema="schema1") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("create table t_bin_persist (b18 binary(18), vb16 varbinary(16))")

    with (
        fakesnow.patch(db_path=db_dir),
        snowflake.connector.connect(database="db1", schema="schema1") as conn,
        conn.cursor(snowflake.connector.DictCursor) as dcur,
    ):
        dcur.execute("show columns in table t_bin_persist")
        rows = {row["column_name"]: row for row in dcur.fetchall()}
        assert rows["B18"]["data_type"] == '{"type":"BINARY","length":18,"byteLength":18,"nullable":true,"fixed":true}'
        assert (
            rows["VB16"]["data_type"] == '{"type":"BINARY","length":16,"byteLength":16,"nullable":true,"fixed":false}'
        )


def test_show_tables_comment(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create table t_comment (a int) comment = 'initial comment'")
    dcur.execute("show tables like 't_comment'")
    assert dcur.fetchall()[0]["comment"] == "initial comment"

    dcur.execute("comment on table t_comment is 'updated comment'")
    dcur.execute("show tables like 't_comment'")
    assert dcur.fetchall()[0]["comment"] == "updated comment"


def test_show_objects_comment(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create table t_comment (a int) comment = 'initial comment'")
    dcur.execute("show objects like 't_comment'")
    assert dcur.fetchall()[0]["comment"] == "initial comment"

    dcur.execute("comment on table t_comment is 'updated comment'")
    dcur.execute("show objects like 't_comment'")
    assert dcur.fetchall()[0]["comment"] == "updated comment"


def test_show_databases(dcur: snowflake.connector.cursor.SnowflakeCursor):
    dcur.execute("show databases")
    assert dcur.fetchall() == [
        {
            "created_on": datetime.datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
            "name": "DB1",
            "is_default": "N",
            "is_current": "N",
            "origin": "",
            "owner": "SYSADMIN",
            "comment": None,
            "options": "",
            "retention_time": 1,
            "kind": "STANDARD",
            "budget": None,
            "owner_role_type": "ROLE",
            "object_visibility": None,
        }
    ]
    # test describe
    assert [r.name for r in (dcur.description or ())] == [
        "created_on",
        "name",
        "is_default",
        "is_current",
        "origin",
        "owner",
        "comment",
        "options",
        "retention_time",
        "kind",
        "budget",
        "owner_role_type",
        "object_visibility",
    ]


@pytest.mark.xfail(
    reason="only partial supports exists to support sqlalchemy, see test_reflect",
)
def test_show_keys(dcur: snowflake.connector.cursor.SnowflakeCursor):
    dcur.execute("CREATE TABLE test_table (id INT PRIMARY KEY, name TEXT UNIQUE)")
    dcur.execute("CREATE TABLE test_table2 (id INT, other_id INT, FOREIGN KEY (other_id) REFERENCES test_table(id))")

    dcur.execute("SHOW PRIMARY KEYS")
    primary_keys = dcur.fetchall()
    assert primary_keys == [
        {
            "created_on": datetime.datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
            "database_name": "DB1",
            "schema_name": "SCHEMA1",
            "table_name": "TEST_TABLE",
            "column_name": "ID",
            "key_sequence": 1,
            "constraint_name": "SYS_CONSTRAINT_DB1_SCHEMA1_TEST_TABLE_ID_pk",
            "rely": "false",
            "comment": None,
        }
    ]

    dcur.execute("SHOW UNIQUE KEYS")
    unique_keys = dcur.fetchall()
    assert unique_keys == [
        {
            "created_on": datetime.datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
            "database_name": "DB1",
            "schema_name": "SCHEMA1",
            "table_name": "TEST_TABLE",
            "column_name": "NAME",
            "key_sequence": 1,
            "constraint_name": "SYS_CONSTRAINT_DB1_SCHEMA1_TEST_TABLE_NAME_uk",
            "rely": "false",
            "comment": None,
        }
    ]

    dcur.execute("SHOW IMPORTED KEYS")
    foreign_keys = dcur.fetchall()
    assert foreign_keys == [
        {
            "created_on": datetime.datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
            "pk_database_name": "DB1",
            "pk_schema_name": "SCHEMA1",
            "pk_table_name": "TEST_TABLE",
            "pk_column_name": "ID",
            "fk_database_name": "DB1",
            "fk_schema_name": "SCHEMA1",
            "fk_table_name": "TEST_TABLE2",
            "fk_column_name": "OTHER_ID",
            "key_sequence": 1,
            "update_rule": "NO ACTION",
            "delete_rule": "NO ACTION",
            "fk_name": "SYS_CONSTRAINT_DB1_SCHEMA1_TEST_TABLE2_OTHER_ID_fk",
            "pk_name": "SYS_CONSTRAINT_DB1_SCHEMA1_TEST_TABLE_ID_pk",
            "deferrability": "NOT DEFERRABLE",
            "rely": "false",
            "comment": None,
        }
    ]

    dcur.execute("SHOW PRIMARY KEYS IN SCHEMA")
    assert dcur.fetchall() == primary_keys

    dcur.execute("SHOW PRIMARY KEYS IN DATABASE")
    assert dcur.fetchall() == primary_keys


def test_show_primary_keys(dcur: snowflake.connector.cursor.SnowflakeCursor):
    dcur.execute("CREATE TABLE example (id int, name varchar, PRIMARY KEY (id, name))")
    dcur.execute("create database db2")
    dcur.execute("create schema db2.schema2")
    dcur.execute("create table db2.schema2.example2 (id int primary key)")

    dcur.execute("show primary keys in account")
    result = dcur.fetchall()

    assert result == [
        {
            "created_on": datetime.datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
            "database_name": "DB1",
            "schema_name": "SCHEMA1",
            "table_name": "EXAMPLE",
            "column_name": "ID",
            "key_sequence": 1,
            "constraint_name": "db1_schema1_example_pkey",
            "rely": "false",
            "comment": None,
        },
        {
            "created_on": datetime.datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
            "database_name": "DB1",
            "schema_name": "SCHEMA1",
            "table_name": "EXAMPLE",
            "column_name": "NAME",
            "key_sequence": 1,
            "constraint_name": "db1_schema1_example_pkey",
            "rely": "false",
            "comment": None,
        },
        {
            "created_on": datetime.datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
            "database_name": "DB2",
            "schema_name": "SCHEMA2",
            "table_name": "EXAMPLE2",
            "column_name": "ID",
            "key_sequence": 1,
            "constraint_name": "db2_schema2_example2_pkey",
            "rely": "false",
            "comment": None,
        },
    ]

    dcur.execute("USE SCHEMA db1.schema1")
    dcur.execute("show primary keys")
    assert dcur.fetchall() == result[:2]

    dcur.execute("show primary keys in schema db1.schema1")
    result2 = dcur.fetchall()
    assert result2 == result[:2]

    # Assertion to sanity check that the above "in schema" filter isn't wrong, and in fact filters
    dcur.execute("show primary keys in schema db1.information_schema")
    result3 = dcur.fetchall()
    assert result3 == []


@pytest.mark.parametrize("kind", ["primary", "unique", "imported"])
def test_show_keys_without_current_database(dcur: snowflake.connector.cursor.SnowflakeCursor, kind: str) -> None:
    dcur.execute("create table example (id int primary key, name varchar unique)")

    with snowflake.connector.connect() as conn, conn.cursor() as cur:
        cur.execute(f"show {kind} keys in account")
        account_keys = cur.fetchall()

        cur.execute(f"show {kind} keys")
        assert cur.fetchall() == account_keys


def test_show_primary_keys_from_table(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute(
        """
        CREATE TABLE test_table (
            ID varchar,
            VERSION varchar,
            PRIMARY KEY (ID, VERSION)
        )
        """
    )

    cur.execute("SHOW PRIMARY KEYS IN test_table")
    pk_result = cur.fetchall()

    pk_columns = [result[4] for result in pk_result]
    assert pk_columns == ["ID", "VERSION"]


def test_show_excludes_fs(_fakesnow: None):
    # when connecting without a database or schema there should be no objects
    with snowflake.connector.connect() as conn, conn.cursor() as cur:
        cur.execute("show objects in account")
        assert cur.fetchall() == []

        cur.execute("show schemas in account")
        assert cur.fetchall() == []


def test_show_objects(dcur: snowflake.connector.cursor.SnowflakeCursor):
    dcur.execute("create table example(x int)")
    dcur.execute("create schema schema2")
    dcur.execute("create view schema2.view1 as select * from schema1.example")

    objects = [
        {
            "created_on": datetime.datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
            "name": "EXAMPLE",
            "kind": "TABLE",
            "database_name": "DB1",
            "schema_name": "SCHEMA1",
        },
        {
            "created_on": datetime.datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
            "name": "VIEW1",
            "kind": "VIEW",
            "database_name": "DB1",
            "schema_name": "SCHEMA2",
        },
    ]

    dcur.execute("show terse objects in db1.schema1")
    assert dcur.fetchall() == [objects[0]]

    dcur.execute("show terse objects in database")
    rows: list[dict] = cast(list[dict], dcur.fetchall())
    assert [r for r in rows if r["schema_name"] != "information_schema"] == objects

    assert [r.name for r in (dcur.description or ())] == ["created_on", "name", "kind", "database_name", "schema_name"]

    dcur.execute("show objects").fetchall()
    assert [r.name for r in (dcur.description or ())] == [
        "created_on",
        "name",
        "database_name",
        "schema_name",
        "kind",
        "comment",
        "cluster_by",
        "rows",
        "bytes",
        "owner",
        "retention_time",
        "owner_role_type",
        "is_hybrid",
        "is_dynamic",
        "is_iceberg",
    ]


def test_show_objects_limit(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create table example1(x int)")
    dcur.execute("create table example2(x int)")

    dcur.execute("show terse objects in db1.schema1 limit 1")
    rows = dcur.fetchall()
    assert len(rows) == 1
    assert rows[0]["name"] in {"EXAMPLE1", "EXAMPLE2"}


def test_show_schemas(dcur: snowflake.connector.cursor.SnowflakeCursor):
    dcur.execute("create database db2")
    dcur.execute("create schema db2.schema2")
    dcur.execute("show terse schemas in database db1 limit 100")
    assert dcur.fetchall() == [
        {
            "created_on": datetime.datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
            "name": "INFORMATION_SCHEMA",
            "kind": None,
            "database_name": "DB1",
            "schema_name": None,
        },
        {
            "created_on": datetime.datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
            "name": "PUBLIC",
            "kind": None,
            "database_name": "DB1",
            "schema_name": None,
        },
        {
            "created_on": datetime.datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
            "name": "SCHEMA1",
            "kind": None,
            "database_name": "DB1",
            "schema_name": None,
        },
    ]
    assert [r.name for r in (dcur.description or ())] == ["created_on", "name", "kind", "database_name", "schema_name"]


def test_show_schemas_like(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create schema ss_a")
    dcur.execute("create schema ss_b")
    dcur.execute("create schema ss_aa")

    dcur.execute("show schemas like 'SS_A'")
    assert [r["name"] for r in dcur.fetchall()] == ["SS_A"]

    dcur.execute("show schemas like ''")
    assert dcur.fetchall() == []


def test_show_schemas_like_is_case_insensitive(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create schema ss_a")

    dcur.execute("show schemas like 'ss_a'")
    assert [r["name"] for r in dcur.fetchall()] == ["SS_A"]


def test_show_schemas_like_wildcard(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create schema ss_a")
    dcur.execute("create schema ss_b")
    dcur.execute("create schema ssxa")

    dcur.execute("show schemas like 'ss_%'")
    assert sorted(r["name"] for r in dcur.fetchall()) == ["SSXA", "SS_A", "SS_B"]

    dcur.execute("show schemas like 'SS_A'")
    assert sorted(r["name"] for r in dcur.fetchall()) == ["SSXA", "SS_A"]


def test_show_schemas_like_in_database(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create schema ss_a")
    dcur.execute("create database db2")
    dcur.execute("create schema db2.ss_a")
    dcur.execute("create schema db2.ss_b")

    dcur.execute("show schemas like 'SS_A' in database db2")
    assert [(r["database_name"], r["name"]) for r in dcur.fetchall()] == [("DB2", "SS_A")]


def test_show_schemas_like_without_current_database(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create schema ss_a")
    dcur.execute("create schema ss_b")

    with snowflake.connector.connect() as conn, conn.cursor(snowflake.connector.cursor.DictCursor) as cur:
        cur.execute("show schemas like 'SS_A'")
        assert [(r["database_name"], r["name"]) for r in cur.fetchall()] == [("DB1", "SS_A")]


def test_show_tables(dcur: snowflake.connector.cursor.SnowflakeCursor):
    dcur.execute("create table table1(x int)")
    dcur.execute("create view view1 as select * from table1")
    dcur.execute("create database db2")
    dcur.execute("create schema db2.schema2")
    dcur.execute("create table db2.schema2.table2(x int)")
    dcur.execute("USE SCHEMA db1.schema1")
    dcur.execute("create schema schema3")
    dcur.execute("create table schema3.table3(x int)")

    table1 = {
        "created_on": datetime.datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
        "name": "TABLE1",
        "kind": "TABLE",
        "database_name": "DB1",
        "schema_name": "SCHEMA1",
    }
    table2 = {
        "created_on": datetime.datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
        "name": "TABLE2",
        "kind": "TABLE",
        "database_name": "DB2",
        "schema_name": "SCHEMA2",
    }
    table3 = {
        "created_on": datetime.datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
        "name": "TABLE3",
        "kind": "TABLE",
        "database_name": "DB1",
        "schema_name": "SCHEMA3",
    }
    foo = {
        "created_on": datetime.datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
        "name": "FOO",
        "kind": "TABLE",
        "database_name": "DB1",
        "schema_name": "SCHEMA1",
    }

    # show in current db/schema
    dcur.execute("USE SCHEMA db1.schema1")
    dcur.execute("show terse tables")
    assert dcur.fetchall() == [table1]

    # in qualified schema
    dcur.execute("show terse tables in db2.schema2")
    assert dcur.fetchall() == [table2]
    dcur.execute("show terse tables in schema db1.schema1")
    assert dcur.fetchall() == [table1]

    # in qualified database
    dcur.execute("show terse tables in database db2")
    assert dcur.fetchall() == [table2]

    # using like
    dcur.execute("create table foo(x int)")
    dcur.execute("show terse tables like 'table%'")
    # should not match show foo
    assert dcur.fetchall() == [table1]

    # in account - ordered by database, schema, name
    dcur.execute("show terse tables in account")
    assert dcur.fetchall() == [
        foo,  # db1
        table1,  # db1
        table3,  # db1
        table2,  # db2
    ]

    # non-terse has all the columns
    dcur.execute("show tables in db1.schema1")
    assert [r.name for r in (dcur.description or ())] == [
        "created_on",
        "name",
        "kind",
        "database_name",
        "schema_name",
        "comment",
        "cluster_by",
        "rows",
        "bytes",
        "owner",
        "retention_time",
        "automatic_clustering",
        "change_tracking",
        "search_optimization",
        "search_optimization_progress",
        "search_optimization_bytes",
        "is_external",
        "enable_schema_evolution",
        "owner_role_type",
        "is_event",
        "budget",
        "is_hybrid",
        "is_iceberg",
        "is_dynamic",
        "is_immutable",
    ]


def test_show_functions(dcur: snowflake.connector.cursor.SnowflakeCursor):
    expected_columns = [
        "created_on",
        "name",
        "schema_name",
        "is_builtin",
        "is_aggregate",
        "is_ansi",
        "min_num_arguments",
        "max_num_arguments",
        "arguments",
        "description",
        "catalog_name",
        "is_table_function",
        "valid_for_clustering",
        "is_secure",
        "secrets",
        "external_access_integrations",
        "is_external_function",
        "language",
        "is_memoizable",
        "is_data_metric",
    ]

    dcur.execute("show functions")
    dcur.fetchall()
    assert [r.name for r in (dcur.description or ())] == expected_columns

    dcur.execute("show user functions")
    assert dcur.fetchall() == []
    assert [r.name for r in (dcur.description or ())] == expected_columns


def test_show_sequences(dcur: snowflake.connector.cursor.SnowflakeCursor):
    dcur.execute("CREATE SEQUENCE seq1 START 5 INCREMENT 2")
    dcur.execute("CREATE SCHEMA schema2")
    dcur.execute("CREATE SEQUENCE schema2.seq2")

    seq1 = {
        "name": "SEQ1",
        "database_name": "DB1",
        "schema_name": "SCHEMA1",
        "next_value": 5,
        "interval": 2,
        "created_on": datetime.datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
        "owner": "SYSADMIN",
        "comment": "",
        "owner_role_type": "ROLE",
        "ordered": "N",
    }
    seq2 = {**seq1, "name": "SEQ2", "schema_name": "SCHEMA2", "next_value": 1, "interval": 1}

    dcur.execute("SHOW SEQUENCES")
    # CREATE SCHEMA makes schema2 the current schema.
    assert dcur.fetchall() == [seq2]
    assert [r.name for r in (dcur.description or ())] == list(seq1.keys())

    dcur.execute("SHOW SEQUENCES IN SCHEMA schema2")
    assert dcur.fetchall() == [seq2]

    dcur.execute("SHOW SEQUENCES IN DATABASE db1")
    assert sorted(cast(list[dict], dcur.fetchall()), key=lambda row: row["name"]) == [seq1, seq2]

    dcur.execute("SHOW SEQUENCES IN ACCOUNT")
    assert sorted(cast(list[dict], dcur.fetchall()), key=lambda row: row["name"]) == [seq1, seq2]


QUOTED_IDENTIFIERS_PARAMETER = {
    "key": "QUOTED_IDENTIFIERS_IGNORE_CASE",
    "value": "false",
    "default": "false",
    "level": "",
    "description": "If true, the case of quoted identifiers is ignored",
    "type": "BOOLEAN",
}
TIMEZONE_PARAMETER = {
    "key": "TIMEZONE",
    "value": "Etc/UTC",
    "default": "America/Los_Angeles",
    "level": "ACCOUNT",
    "description": "time zone",
    "type": "STRING",
}
SESSION_PARAMETERS = [QUOTED_IDENTIFIERS_PARAMETER, TIMEZONE_PARAMETER]


def test_show_parameters_comments(dcur: snowflake.connector.cursor.SnowflakeCursor):
    dcur.execute("SHOW PARAMETERS /* comment */ LIKE 'TIMEZONE'")
    assert dcur.fetchall() == [TIMEZONE_PARAMETER]


def test_show_parameters_columns(dcur: snowflake.connector.cursor.SnowflakeCursor):
    dcur.execute("SHOW PARAMETERS LIKE 'QUOTED_IDENTIFIERS_IGNORE_CASE'")
    dcur.fetchall()
    assert [r.name for r in (dcur.description or ())] == ["key", "value", "default", "level", "description", "type"]


def test_show_parameters_like_is_case_insensitive(dcur: snowflake.connector.cursor.SnowflakeCursor):
    dcur.execute("SHOW PARAMETERS LIKE 'timezone'")
    assert dcur.fetchall() == [TIMEZONE_PARAMETER]


def test_show_parameters_like_wildcard(dcur: snowflake.connector.cursor.SnowflakeCursor):
    dcur.execute("SHOW PARAMETERS LIKE 'QUOTED%'")
    assert dcur.fetchall() == [QUOTED_IDENTIFIERS_PARAMETER]


@pytest.mark.parametrize("scope", ["", " IN SESSION", " FOR SESSION"])
def test_show_parameters_contains_supported_session_parameters(
    dcur: snowflake.connector.cursor.SnowflakeCursor, scope: str
):
    dcur.execute(f"SHOW PARAMETERS{scope}")
    parameters = dcur.fetchall()
    assert all(parameter in parameters for parameter in SESSION_PARAMETERS)


def test_show_procedures(dcur: snowflake.connector.cursor.SnowflakeCursor):
    dcur.execute("show procedures")
    dcur.fetchall()

    # Check for expected column names in description
    assert [r.name for r in (dcur.description or ())] == [
        "created_on",
        "name",
        "schema_name",
        "is_builtin",
        "is_aggregate",
        "is_ansi",
        "min_num_arguments",
        "max_num_arguments",
        "arguments",
        "description",
        "catalog_name",
        "is_table_function",
        "valid_for_clustering",
        "is_secure",
        "secrets",
        "external_access_integrations",
    ]


def test_show_views(dcur: snowflake.connector.cursor.SnowflakeCursor):
    dcur.execute("create table example(x int)")
    dcur.execute("create view view1 as select * from example")
    dcur.execute("create schema schema2")
    dcur.execute("show terse views")
    objects = [
        {
            "created_on": datetime.datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
            "name": "VIEW1",
            "kind": "VIEW",
            "database_name": "DB1",
            "schema_name": "SCHEMA1",
        },
    ]
    assert dcur.fetchall() == []
    dcur.execute("show terse views in db1.schema1")
    assert dcur.fetchall() == objects
    assert [r.name for r in (dcur.description or ())] == [
        "created_on",
        "name",
        "kind",
        "database_name",
        "schema_name",
    ]

    dcur.execute("show terse views in account")
    assert dcur.fetchall() == objects

    dcur.execute("show terse views in schema schema2")
    assert dcur.fetchall() == []

    dcur.execute("show views in db1.schema1")
    assert [r.name for r in (dcur.description or ())] == [
        "created_on",
        "name",
        "reserved",
        "database_name",
        "schema_name",
        "owner",
        "comment",
        "text",
        "is_secure",
        "is_materialized",
        "owner_role_type",
        "change_tracking",
    ]


def test_show_warehouses(dcur: snowflake.connector.cursor.SnowflakeCursor):
    dcur.execute("show warehouses")
    dcur.fetchall()

    # Check for expected column names in description
    assert [r.name for r in (dcur.description or ())] == [
        "name",
        "state",
        "type",
        "size",
        "min_cluster_count",
        "max_cluster_count",
        "started_clusters",
        "running",
        "queued",
        "is_default",
        "is_current",
        "auto_suspend",
        "auto_resume",
        "available",
        "provisioning",
        "quiescing",
        "other",
        "created_on",
        "resumed_on",
        "updated_on",
        "owner",
        "comment",
        "enable_query_acceleration",
        "query_acceleration_max_scale_factor",
        "resource_monitor",
        "actives",
        "pendings",
        "failed",
        "suspended",
        "uuid",
        "scaling_policy",
        "budget",
        "owner_role_type",
        "resource_constraint",
    ]


_SHOW_INDEXES_IN_TABLE_METADATA = [
    IsResultMetadata(name="created_on"),
    IsResultMetadata(name="name", type_code=2),
    IsResultMetadata(name="is_unique", type_code=2),
    IsResultMetadata(name="table", type_code=2),
    IsResultMetadata(name="key_expressions", type_code=2),
    IsResultMetadata(name="included_expressions", type_code=2),
    IsResultMetadata(name="database_name", type_code=2),
    IsResultMetadata(name="schema_name", type_code=2),
    IsResultMetadata(name="owner", type_code=2),
    IsResultMetadata(name="status", type_code=2),
    IsResultMetadata(name="status_info", type_code=2),
    IsResultMetadata(name="owner_role_type", type_code=2),
    IsResultMetadata(name="kind", type_code=2),
    IsResultMetadata(name="progress_percentage", type_code=0, precision=9, scale=0),
    IsResultMetadata(name="storage_bytes", type_code=0, precision=38, scale=0),
]


# SHOW INDEXES outside a table, and in a hybrid table, have these columns
_SHOW_INDEXES_METADATA = [
    IsResultMetadata(name="created_on"),
    IsResultMetadata(name="name", type_code=2),
    IsResultMetadata(name="is_unique", type_code=2),
    IsResultMetadata(name="table", type_code=2),
    IsResultMetadata(name="columns", type_code=2),
    IsResultMetadata(name="included_columns", type_code=2),
    IsResultMetadata(name="database_name", type_code=2),
    IsResultMetadata(name="schema_name", type_code=2),
    IsResultMetadata(name="owner", type_code=2),
    IsResultMetadata(name="status", type_code=2),
    IsResultMetadata(name="status_info", type_code=2),
    IsResultMetadata(name="owner_role_type", type_code=2),
]


@pytest.mark.parametrize("target", ["example", 'db1."other".t2', '"std_lower"', "tmp_tbl", "v_tbl"])
def test_show_indexes_in_table(dcur: snowflake.connector.cursor.DictCursor, target: str) -> None:
    dcur.execute("create table example (id int primary key, code varchar unique, name varchar)")
    dcur.execute('create schema "other"')
    dcur.execute('create table "other".t2 (id int primary key)')
    dcur.execute("use schema db1.schema1")
    dcur.execute('create table "std_lower" (id int primary key)')
    dcur.execute("create temporary table tmp_tbl (id int primary key)")
    dcur.execute('create view v_tbl as select id from "std_lower"')

    dcur.execute(f"show indexes in table {target}")

    assert dcur.fetchall() == []
    assert dcur.description == _SHOW_INDEXES_IN_TABLE_METADATA


def _hybrid_indexes(dcur: snowflake.connector.cursor.DictCursor, table: str = "example") -> list[tuple]:
    # Check index identity columns; row order is unspecified and a newly added index may still be building
    dcur.execute(f"show indexes in table {table}")
    return sorted((r["name"], r["is_unique"], r["table"], r["columns"], r["included_columns"]) for r in dcur.fetchall())


def test_show_indexes_in_hybrid_table(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create hybrid table example (id int primary key, code varchar unique)")

    assert _hybrid_indexes(dcur) == [
        ("SYS_INDEX_EXAMPLE_PRIMARY", "Y", "EXAMPLE", "[ID]", "[]"),
        ("SYS_INDEX_EXAMPLE_UNIQUE_CODE", "Y", "EXAMPLE", "[CODE]", "[]"),
    ]
    assert dcur.description == _SHOW_INDEXES_METADATA


def test_show_indexes_in_hybrid_table_named_unique_on_alter(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create hybrid table example (id int primary key, code varchar unique, b varchar)")
    dcur.execute("alter table example add constraint example_unique_b unique (b)")

    assert _hybrid_indexes(dcur) == [
        ("EXAMPLE_UNIQUE_B", "Y", "EXAMPLE", "[B]", "[]"),
        ("SYS_INDEX_EXAMPLE_PRIMARY", "Y", "EXAMPLE", "[ID]", "[]"),
        ("SYS_INDEX_EXAMPLE_UNIQUE_CODE", "Y", "EXAMPLE", "[CODE]", "[]"),
    ]


def test_show_indexes_in_hybrid_table_table_level_keys(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create hybrid table example (id int, a varchar, b varchar, primary key (id), unique (a, b))")

    assert _hybrid_indexes(dcur) == [
        ("SYS_INDEX_EXAMPLE_PRIMARY", "Y", "EXAMPLE", "[ID]", "[]"),
        ("SYS_INDEX_EXAMPLE_UNIQUE_A_B", "Y", "EXAMPLE", "[A, B]", "[]"),
    ]


def test_show_indexes_in_hybrid_table_named_unique_on_create(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create hybrid table example (id int primary key, b varchar, constraint example_unique_b unique (b))")

    assert _hybrid_indexes(dcur) == [
        ("EXAMPLE_UNIQUE_B", "Y", "EXAMPLE", "[B]", "[]"),
        ("SYS_INDEX_EXAMPLE_PRIMARY", "Y", "EXAMPLE", "[ID]", "[]"),
    ]


def test_show_indexes_in_hybrid_table_ignores_primary_key_name(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create hybrid table example (id int, constraint example_pk primary key (id))")

    assert _hybrid_indexes(dcur) == [("SYS_INDEX_EXAMPLE_PRIMARY", "Y", "EXAMPLE", "[ID]", "[]")]


def test_show_indexes_in_hybrid_table_public_fallback(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create hybrid table db1.public.example (id int primary key)")
    dcur.execute("use schema db1.schema1")

    assert _hybrid_indexes(dcur) == [("SYS_INDEX_EXAMPLE_PRIMARY", "Y", "EXAMPLE", "[ID]", "[]")]


def test_show_indexes_in_hybrid_table_after_rename_column(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create hybrid table example (id int primary key, code varchar unique)")

    dcur.execute("alter table example rename column code to name")

    assert _hybrid_indexes(dcur) == [
        ("SYS_INDEX_EXAMPLE_PRIMARY", "Y", "EXAMPLE", "[ID]", "[]"),
        ("SYS_INDEX_EXAMPLE_UNIQUE_CODE", "Y", "EXAMPLE", "[NAME]", "[]"),
    ]


def test_show_indexes_in_hybrid_table_after_rename_table(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create hybrid table example_temp (id int primary key, code varchar unique)")

    dcur.execute("alter table example_temp rename to example")

    assert _hybrid_indexes(dcur) == [
        ("SYS_INDEX_EXAMPLE_TEMP_PRIMARY", "Y", "EXAMPLE", "[ID]", "[]"),
        ("SYS_INDEX_EXAMPLE_TEMP_UNIQUE_CODE", "Y", "EXAMPLE", "[CODE]", "[]"),
    ]


def test_show_indexes_in_hybrid_table_qualified_lowercase(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute('create schema "other"')
    dcur.execute('create hybrid table "other"."h_low" ("id" int primary key, "code" varchar unique)')
    dcur.execute("use schema db1.schema1")

    dcur.execute('show indexes in table db1."other"."h_low"')
    fields = ("name", "table", "columns", "database_name", "schema_name", "status_info", "owner_role_type")
    rows = sorted(tuple(r[f] for f in fields) for r in dcur.fetchall())

    assert rows == [
        ("SYS_INDEX_h_low_PRIMARY", "h_low", "[id]", "DB1", "other", "", "ROLE"),
        ("SYS_INDEX_h_low_UNIQUE_code", "h_low", "[code]", "DB1", "other", "", "ROLE"),
    ]


def test_show_indexes_temp_table_shadows_hybrid_table(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create hybrid table shadow_t (id int primary key)")
    dcur.execute("create temporary table shadow_t (id int)")

    dcur.execute("show indexes in table shadow_t")

    assert dcur.fetchall() == []
    assert dcur.description == _SHOW_INDEXES_IN_TABLE_METADATA


@pytest.mark.parametrize("kind", ["tables", "objects"])
def test_show_is_hybrid(dcur: snowflake.connector.cursor.DictCursor, kind: str) -> None:
    dcur.execute("create hybrid table hybrid_example (id int primary key)")
    dcur.execute("create table standard_example (id int primary key)")

    dcur.execute(f"show {kind}")

    assert sorted((r["name"], r["is_hybrid"]) for r in dcur.fetchall()) == [
        ("HYBRID_EXAMPLE", "Y"),
        ("STANDARD_EXAMPLE", "N"),
    ]


@pytest.mark.parametrize(
    "scope",
    [
        "",
        "IN ACCOUNT",
        "IN DATABASE",
        "IN DATABASE db2",
        "IN SCHEMA",
        'IN SCHEMA "other"',
        "IN SCHEMA db2.schema2",
        'IN "other"',
        "IN TABLE",
    ],
)
def test_show_indexes_non_table_scopes(dcur: snowflake.connector.cursor.DictCursor, scope: str) -> None:
    dcur.execute("create table t1 (id int primary key)")
    dcur.execute('create schema "other"')
    dcur.execute("create database db2")
    dcur.execute("create schema db2.schema2")
    dcur.execute("use schema db1.schema1")

    dcur.execute(f"show indexes {scope}")

    assert dcur.fetchall() == []
    assert dcur.description == _SHOW_INDEXES_METADATA


@pytest.mark.parametrize(
    "query",
    [
        "show terse indexes",
        "show terse indexes in table example",
    ],
)
def test_show_indexes_terse(dcur: snowflake.connector.cursor.DictCursor, query: str) -> None:
    dcur.execute("create table example (id int primary key)")

    dcur.execute(query)

    assert dcur.fetchall() == []
    assert dcur.description == [
        IsResultMetadata(name="created_on"),
        IsResultMetadata(name="name", type_code=2),
        IsResultMetadata(name="kind", type_code=2),
        IsResultMetadata(name="database_name", type_code=2),
        IsResultMetadata(name="schema_name", type_code=2),
    ]


@pytest.mark.parametrize(
    "query",
    [
        "show indexes like '%foo%' in table example",
        "show indexes in table example starts with 'idx'",
        "show indexes in table example limit 5 from 'idx'",
    ],
)
def test_show_indexes_clauses(dcur: snowflake.connector.cursor.DictCursor, query: str) -> None:
    dcur.execute("create table example (id int primary key)")

    dcur.execute(query)

    assert dcur.fetchall() == []
    assert dcur.description == _SHOW_INDEXES_IN_TABLE_METADATA


@pytest.mark.parametrize(
    ("query", "errno", "sqlstate"),
    [
        ("show indexes in table nonexistent", 2003, "42S02"),
        ("show terse indexes in table nonexistent", 2003, "42S02"),
        ("show indexes in schema nonexistent", 2043, "02000"),
        ("show indexes in database nonexistent", 2043, "02000"),
        ("show indexes in example", 2043, "02000"),
        ("show indexes in view v_tbl", 2041, "42601"),
    ],
)
def test_show_indexes_errors(
    dcur: snowflake.connector.cursor.DictCursor, query: str, errno: int, sqlstate: str
) -> None:
    dcur.execute("create table example (id int primary key)")
    dcur.execute("create view v_tbl as select id from example")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute(query)

    assert excinfo.value.errno == errno
    assert excinfo.value.sqlstate == sqlstate


def test_show_schemas_in_database_without_keyword(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create schema ss_a")
    dcur.execute("create database db2")
    dcur.execute("create schema db2.ss_b")

    dcur.execute("show schemas in db2")
    assert [(r["database_name"], r["name"]) for r in dcur.fetchall()] == [
        ("DB2", "INFORMATION_SCHEMA"),
        ("DB2", "PUBLIC"),
        ("DB2", "SS_B"),
    ]


@pytest.fixture
def qdcur(_fakesnow: None) -> Iterator[snowflake.connector.cursor.DictCursor]:
    with (
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor(snowflake.connector.cursor.DictCursor) as cur,
    ):
        yield cur


def test_show_tables_like_qmark(qdcur: snowflake.connector.cursor.DictCursor) -> None:
    qdcur.execute("create table t1 (id int)")
    qdcur.execute("create table t2 (id int)")

    qdcur.execute("show tables like ?", ("T1",))
    assert [r["name"] for r in qdcur.fetchall()] == ["T1"]


def test_show_tables_limit_qmark(qdcur: snowflake.connector.cursor.DictCursor) -> None:
    qdcur.execute("create table t1 (id int)")
    qdcur.execute("create table t2 (id int)")

    qdcur.execute("show tables limit ?", (1,))
    assert len(qdcur.fetchall()) == 1


def test_show_tables_like_and_limit_qmark(qdcur: snowflake.connector.cursor.DictCursor) -> None:
    qdcur.execute("create table t1 (id int)")
    qdcur.execute("create table t2 (id int)")
    qdcur.execute("create table other (id int)")

    qdcur.execute("show tables like ? limit ?", ("T%", 1))
    assert [r["name"] for r in qdcur.fetchall()] == ["T1"]


def test_show_tables_like_missing_binding_raises(qdcur: snowflake.connector.cursor.DictCursor) -> None:
    qdcur.execute("create table t1 (id int)")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        qdcur.execute("show tables like ?")

    assert excinfo.value.errno == 2049
    assert excinfo.value.sqlstate == "42601"


def test_show_parameters_like_qmark(qdcur: snowflake.connector.cursor.DictCursor) -> None:
    qdcur.execute("show parameters like ?", ("TIME%",))
    assert qdcur.fetchall() == [TIMEZONE_PARAMETER]


def test_show_schemas_like_and_limit_qmark(qdcur: snowflake.connector.cursor.DictCursor) -> None:
    qdcur.execute("create schema ss_a")
    qdcur.execute("create schema ss_b")
    qdcur.execute("create schema other")

    qdcur.execute("show schemas like ? limit ?", ("SS_%", 1))
    assert [r["name"] for r in qdcur.fetchall()] == ["SS_A"]


def test_show_databases_like_qmark(qdcur: snowflake.connector.cursor.DictCursor) -> None:
    qdcur.execute("create database alpha_db")
    qdcur.execute("create database beta_db")

    qdcur.execute("show databases like ?", ("ALPHA_%",))
    assert [r["name"] for r in qdcur.fetchall()] == ["ALPHA_DB"]


@pytest.fixture
def ndcur(_fakesnow: None) -> Iterator[snowflake.connector.cursor.DictCursor]:
    with (
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="numeric") as conn,
        conn.cursor(snowflake.connector.cursor.DictCursor) as cur,
    ):
        yield cur


def test_show_tables_like_and_limit_numeric_reversed(ndcur: snowflake.connector.cursor.DictCursor) -> None:
    ndcur.execute("create table t1 (id int)")
    ndcur.execute("create table t2 (id int)")
    ndcur.execute("create table other (id int)")

    ndcur.execute("show tables like :2 limit :1", (1, "T%"))
    rows = ndcur.fetchall()
    assert len(rows) == 1
    assert rows[0]["name"].startswith("T")


def test_show_parameters_numbered_binds(ndcur: snowflake.connector.cursor.DictCursor) -> None:
    rows = ndcur.execute("SHOW PARAMETERS LIKE :1", ["TIMEZONE"]).fetchall()
    assert len(rows) == 1
    assert rows[0]["key"] == "TIMEZONE"
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc:
        ndcur.execute("SHOW PARAMETERS LIKE :0", ["TIMEZONE"])
    assert exc.value.errno == 2049
    assert exc.value.sqlstate == "42601"


def test_show_schemas_in_table_raises(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create database db2")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute("show schemas in table db2")

    assert excinfo.value.errno == 2041
    assert excinfo.value.sqlstate == "42601"
    assert "Cannot show objects of type SCHEMA in TABLE" in str(excinfo.value)


def test_show_schemas_in_multipart_name_raises(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create database db2")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute("show schemas in db1.db2")

    assert excinfo.value.errno == 2043
    assert excinfo.value.sqlstate == "02000"
