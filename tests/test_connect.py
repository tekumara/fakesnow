# ruff: noqa: E501

from __future__ import annotations

import concurrent.futures
import datetime
import tempfile
from pathlib import Path

import pytest
import snowflake.connector
import snowflake.connector.cursor
import snowflake.connector.pandas_tools

import fakesnow
from tests.utils import indent


def test_close_conn(conn: snowflake.connector.SnowflakeConnection):
    assert not conn.is_closed()

    conn.close()
    with pytest.raises(snowflake.connector.errors.DatabaseError) as excinfo:
        conn.execute_string("select 1")

    # actual snowflake error message is:
    # 250002 (08003): Connection is closed
    assert "250002 (08003)" in str(excinfo.value)

    assert conn.is_closed()


def test_close_cur(cur: snowflake.connector.cursor.SnowflakeCursor):
    assert cur.close() is True


def test_connect_auto_create(_fakesnow: None):
    with snowflake.connector.connect(database="db1", schema="schema1"):
        # creates db1 and schema1
        pass

    with snowflake.connector.connect(database="db1", schema="schema1"):
        # connects again and reuses db1 and schema1
        pass


def test_connect_different_sessions_use_database(_fakesnow_no_auto_create: None):
    # connect without default database and schema
    with snowflake.connector.connect() as conn1, conn1.cursor() as cur:
        # use the table's fully qualified name
        cur.execute("create database marts")
        cur.execute("create schema marts.jaffles")
        cur.execute("create table marts.jaffles.customers (ID int, FIRST_NAME varchar, LAST_NAME varchar)")
        cur.execute("insert into marts.jaffles.customers values (1, 'Jenny', 'P')")

        # use database and schema
        cur.execute("use database marts")
        assert cur.fetchall() == [("Statement executed successfully.",)]
        assert (description := cur.description) is not None and description[0].name == "status"

        cur.execute("use schema jaffles")
        assert cur.fetchall() == [("Statement executed successfully.",)]
        assert (description := cur.description) is not None and description[0].name == "status"

        cur.execute("insert into customers values (2, 'Jasper', 'M')")

    # in a separate connection, connect using the database and schema from above
    with snowflake.connector.connect(database="marts", schema="jaffles") as conn2, conn2.cursor() as cur:
        cur.execute("select id, first_name, last_name from customers")
        assert cur.fetchall() == [(1, "Jenny", "P"), (2, "Jasper", "M")]


def test_connect_concurrently(_fakesnow: None) -> None:
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
        future_a = executor.submit(snowflake.connector.connect)
        future_b = executor.submit(snowflake.connector.connect)

        futures = [future_a, future_b]

        for future in concurrent.futures.as_completed(futures):
            # exceptions if any will be raised here. we want to avoid
            # duckdb.duckdb.TransactionException: TransactionContext Error: Catalog write-write conflict
            _ = future.result()


def test_connect_db_path_can_create_database() -> None:
    with tempfile.TemporaryDirectory(prefix="fakesnow-test") as db_path, fakesnow.patch(db_path=db_path):
        cursor = snowflake.connector.connect().cursor()
        cursor.execute("CREATE DATABASE db2")


def test_create_database_registers_macros() -> None:
    # _fs_* macros must be registered for databases created via CREATE DATABASE,
    # not only for databases passed at connect time (issue #347)
    with fakesnow.patch(), snowflake.connector.connect() as conn:
        cur = conn.cursor()
        cur.execute("CREATE DATABASE foo")
        cur.execute("USE DATABASE foo")
        cur.execute("CREATE SCHEMA foo.bar")
        cur.execute("USE SCHEMA foo.bar")
        # TO_TIMESTAMP_NTZ relies on _fs_to_timestamp macro
        result = cur.execute("SELECT TO_TIMESTAMP_NTZ('1672531200', 0)").fetchone()
        assert result is not None
        # LATERAL FLATTEN relies on _fs_flatten macro
        cur.execute("CREATE TABLE foo.bar.t (arr ARRAY)")
        cur.execute("INSERT INTO foo.bar.t SELECT ARRAY_CONSTRUCT(1, 2, 3)")
        rows = cur.execute("SELECT value FROM foo.bar.t, LATERAL FLATTEN(INPUT => arr)").fetchall()
        assert len(rows) == 3


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("SELECT VALUE FROM TABLE(FLATTEN(INPUT => ARRAY_CONSTRUCT(1, 2)))", [("1",), ("2",)]),
        ("SELECT ROUND(HAVERSINE(0, 0, 1, 1), 2)", [(157.25,)]),
        ("SELECT OBJECT_CONSTRUCT('a', 1)", [('{\n  "a": 1\n}',)]),
        ("SELECT OBJECT_CONSTRUCT(*) FROM (SELECT 1 AS a)", [('{\n  "A": 1\n}',)]),
        ("SELECT TO_TIMESTAMP_NTZ(0)", [(datetime.datetime(1970, 1, 1, 0, 0),)]),
        (
            "SELECT TO_VARCHAR(CONVERT_TIMEZONE('America/New_York', '2024-01-15 15:00:00 +00:00'::timestamp_tz), 'HH24:MI TZH:TZM')",
            [("10:00 -05:00",)],
        ),
        ("SELECT DATE_TRUNC('month', TO_DATE('2023-05-15'))", [(datetime.date(2023, 5, 1),)]),
    ],
)
def test_macros_without_current_database(_fakesnow: None, query: str, expected: list[tuple[object, ...]]) -> None:
    with snowflake.connector.connect() as conn, conn.cursor() as cur:
        assert indent(cur.execute(query).fetchall()) == expected


def test_connect_db_path_reuse():
    with tempfile.TemporaryDirectory(prefix="fakesnow-test") as db_path:
        with (
            fakesnow.patch(db_path=db_path),
            snowflake.connector.connect(database="db1", schema="schema1") as conn,
            conn.cursor() as cur,
        ):
            # creates db1.schema1.example
            cur.execute("create table example (x int)")
            cur.execute("insert into example values (420)")

        # reconnect
        with (
            fakesnow.patch(db_path=db_path),
            snowflake.connector.connect(database="db1", schema="schema1") as conn,
            conn.cursor() as cur,
        ):
            assert cur.execute("select * from example").fetchall() == [(420,)]


def test_connect_db_path_doesnt_exist():
    with fakesnow.patch(db_path="db-path-foobar"):
        with pytest.raises(NotADirectoryError) as excinfo:
            snowflake.connector.connect(database="db1")

        assert "No such directory: 'db-path-foobar'. Please ensure db_path exists." in str(excinfo.value)


def test_connect_information_schema():
    with fakesnow.patch(create_schema_on_connect=False):
        conn = snowflake.connector.connect(database="db1", schema="information_schema")
        assert conn.schema == "INFORMATION_SCHEMA"
        with conn, conn.cursor() as cur:
            # shouldn't fail
            cur.execute("SELECT * FROM databases")


def test_connect_current_version(cur: snowflake.connector.cursor.SnowflakeCursor):
    version = cur.execute("SELECT CURRENT_VERSION()").fetchone()

    assert version == ("10.0.0",)


def test_connect_then_unset_schema(_fakesnow: None):
    with snowflake.connector.connect(database="db1", schema="schema1") as conn, conn.cursor() as cur:
        # dropping PUBLIC then calling USE DATABASE leaves no current schema
        cur.execute("DROP SCHEMA db1.PUBLIC")
        cur.execute("USE DATABASE db1")
        assert cur.execute("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()").fetchall() == [("DB1", None)]

        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            cur.execute("create table customers (ID int, FIRST_NAME varchar, LAST_NAME varchar)")

        assert (
            "090106 (22000): Cannot perform CREATE TABLE. This session does not have a current schema. Call 'USE SCHEMA', or use a qualified name."
            in str(excinfo.value)
        )


def test_connect_without_database(_fakesnow_no_auto_create: None):
    with snowflake.connector.connect() as conn, conn.cursor() as cur:
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            cur.execute("select * from customers")

        # actual snowflake error message is:
        #
        # 002003 (42S02): SQL compilation error:
        # Object 'CUSTOMERS' does not exist or not authorized.
        # assert (
        #     "002003 (42S02): Catalog Error: Table with name customers does not exist!"
        #     in str(excinfo.value)
        # )

        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            cur.execute("select * from jaffles.customers")

        assert (
            "090105 (22000): Cannot perform SELECT. This session does not have a current database. Call 'USE DATABASE', or use a qualified name."
            in str(excinfo.value)
        )

        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            cur.execute("create schema jaffles")

        assert (
            "090105 (22000): Cannot perform CREATE SCHEMA. This session does not have a current database. Call 'USE DATABASE', or use a qualified name."
            in str(excinfo.value)
        )

        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            cur.execute("use schema jaffles")

        # assert (
        #     "002043 (02000): SQL compilation error:\nObject does not exist, or operation cannot be performed."
        #     in str(excinfo.value)
        # )

        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            cur.execute("create table customers (ID int, FIRST_NAME varchar, LAST_NAME varchar)")

        assert (
            "090105 (22000): Cannot perform CREATE TABLE. This session does not have a current database. Call 'USE DATABASE', or use a qualified name."
            in str(excinfo.value)
        )

        cur.execute("create database db1")
        # should succeed even though there is no current database (used by dbeaver)
        cur.execute("show objects in schema db1.information_schema")

        # test description works without database
        assert cur.execute("SELECT 1").fetchall() == [(1,)]
        assert cur.description


def test_connect_with_fully_qualified_table_in_cte_without_current_database(_fakesnow_no_auto_create: None):
    with snowflake.connector.connect() as conn, conn.cursor() as cur:
        cur.execute("CREATE DATABASE IF NOT EXISTS DB1")
        cur.execute("CREATE SCHEMA IF NOT EXISTS DB1.S1")
        cur.execute("CREATE TABLE IF NOT EXISTS DB1.S1.T1 (id INT)")
        cur.execute("INSERT INTO DB1.S1.T1 VALUES (1)")

        assert cur.execute("SELECT id FROM DB1.S1.T1").fetchall() == [(1,)]
        assert cur.execute("WITH cte AS (SELECT id FROM DB1.S1.T1) SELECT id FROM cte").fetchall() == [(1,)]


def test_connect_without_schema(_fakesnow: None):
    # database will be created but not schema
    with snowflake.connector.connect(database="marts") as conn, conn.cursor() as cur:
        assert not conn.schema

        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            cur.execute("select * from customers")

        # actual snowflake error message is:
        #
        # 002003 (42S02): SQL compilation error:
        # Object 'CUSTOMERS' does not exist or not authorized.
        # assert (
        #     "002003 (42S02): Catalog Error: Table with name customers does not exist!"
        #     in str(excinfo.value)
        # )

        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            cur.execute("create table customers (ID int, FIRST_NAME varchar, LAST_NAME varchar)")

        assert (
            "090106 (22000): Cannot perform CREATE TABLE. This session does not have a current schema. Call 'USE SCHEMA', or use a qualified name."
            in str(excinfo.value)
        )

        # test description works without schema
        assert cur.execute("SELECT 1").fetchall() == [(1,)]
        assert cur.description

        conn.execute_string("CREATE SCHEMA schema1; USE SCHEMA schema1;")
        assert conn.schema == "SCHEMA1"


def test_connect_with_non_existent_db_or_schema(_fakesnow_no_auto_create: None):
    # can connect with db that doesn't exist
    with snowflake.connector.connect(database="marts") as conn, conn.cursor() as cur:
        # but no valid database set
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            cur.execute("create table foobar (i int)")

        assert (
            "090105 (22000): Cannot perform CREATE TABLE. This session does not have a current database. Call 'USE DATABASE', or use a qualified name."
            in str(excinfo.value)
        )

        # database still present on connection
        assert conn.database == "MARTS"

        cur.execute("CREATE database marts")

    # can connect with schema that doesn't exist
    with snowflake.connector.connect(database="marts", schema="jaffles") as conn, conn.cursor() as cur:
        # but no valid schema set
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            cur.execute("create table foobar (i int)")

        assert (
            "090106 (22000): Cannot perform CREATE TABLE. This session does not have a current schema. Call 'USE SCHEMA', or use a qualified name."
            in str(excinfo.value)
        )

        # schema still present on connection
        assert conn.schema == "JAFFLES"


def test_current_database_schema(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor(snowflake.connector.cursor.DictCursor) as cur:
        cur.execute("select current_database(), current_schema()")

        assert cur.fetchall() == [
            {"current_database()": "DB1", "current_schema()": "SCHEMA1"},
        ]


def test_create_schema_makes_it_current(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("CREATE SCHEMA schema2")
    dcur.execute("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()")

    assert dcur.fetchall() == [{"current_database()": "DB1", "current_schema()": "SCHEMA2"}]


def test_use_qualified_schema_updates_current_database(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("CREATE DATABASE db2")
    dcur.execute("CREATE SCHEMA db2.schema2")
    dcur.execute("USE SCHEMA db1.schema1")
    dcur.execute("USE SCHEMA db2.schema2")
    dcur.execute("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()")

    assert dcur.fetchall() == [{"current_database()": "DB2", "current_schema()": "SCHEMA2"}]


def test_use_database_resets_schema_to_public(conn: snowflake.connector.SnowflakeConnection) -> None:
    with conn.cursor() as cur:
        cur.execute("CREATE DATABASE db2")
        cur.execute("USE DATABASE db2")

        assert conn.database == "DB2"
        assert conn.schema == "PUBLIC"
        assert cur.execute("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()").fetchall() == [("DB2", "PUBLIC")]
        # Verify schema_set is True (unqualified DDL succeeds rather than raising 090106)
        cur.execute("CREATE TABLE t (id INT)")


def test_drop_current_schema_falls_back_to_public(conn: snowflake.connector.SnowflakeConnection) -> None:
    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA schema1")

        assert conn.schema == "PUBLIC"
        assert cur.execute("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()").fetchall() == [("DB1", "PUBLIC")]


def test_drop_current_public_schema_unsets_schema(conn: snowflake.connector.SnowflakeConnection) -> None:
    with conn.cursor() as cur:
        cur.execute("USE DATABASE db1")
        cur.execute("DROP SCHEMA PUBLIC")

        assert cur.execute("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()").fetchall() == [("DB1", None)]

        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            cur.execute("CREATE TABLE t (id INT)")
        assert (excinfo.value.errno, excinfo.value.sqlstate) == (90106, "22000")


def test_drop_schema_in_other_database_preserves_current_schema(conn: snowflake.connector.SnowflakeConnection) -> None:
    with conn.cursor() as cur:
        cur.execute("CREATE DATABASE db2")
        cur.execute("CREATE SCHEMA db2.schema1")
        cur.execute("USE SCHEMA db1.schema1")
        cur.execute("DROP SCHEMA db2.schema1")

        assert conn.database == "DB1"
        assert conn.schema == "SCHEMA1"
        assert cur.execute("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()").fetchall() == [("DB1", "SCHEMA1")]


def test_current_database_and_schema_when_unset(_fakesnow: None) -> None:
    with snowflake.connector.connect() as conn, conn.cursor() as cur:
        assert cur.execute("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()").fetchall() == [(None, None)]

    with snowflake.connector.connect(database="marts") as conn, conn.cursor() as cur:
        assert cur.execute("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()").fetchall() == [("MARTS", None)]


@pytest.mark.parametrize(
    ("schema", "drop_sql"),
    [("s_drop1", "drop schema s_drop1"), ("s_drop2", "drop schema db1.s_drop2")],
)
def test_drop_schema_clears_column_meta_and_constraints(
    cur: snowflake.connector.cursor.SnowflakeCursor, schema: str, drop_sql: str
) -> None:
    cur.execute(f"create schema {schema}")
    cur.execute(f"create table {schema}.t_gone (id int primary key, ts timestamp_ntz(0))")
    cur.execute(drop_sql)
    cur.execute(f"create schema {schema}")
    assert cur.execute(f"show primary keys in schema db1.{schema}").fetchall() == []
    cur.execute(f"create table {schema}.t_gone (ts timestamp_ntz)")
    cur.execute(f"select ts from {schema}.t_gone")
    assert cur.description is not None
    assert cur.description[0].scale == 9


def test_drop_schema_clears_persisted_column_meta_on_reopen(tmp_path: Path) -> None:
    db_dir = tmp_path / "drop_schema_meta"
    db_dir.mkdir()
    with (
        fakesnow.patch(db_path=db_dir),
        snowflake.connector.connect(database="db1", schema="schema1") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("create schema s_gone")
        cur.execute("create table s_gone.t_gone (ts timestamp_ntz(0))")
        cur.execute("drop schema s_gone")

    with (
        fakesnow.patch(db_path=db_dir),
        snowflake.connector.connect(database="db1", schema="schema1") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("create schema s_gone")
        cur.execute("create table s_gone.t_gone (ts timestamp_ntz)")
        cur.execute("select ts from s_gone.t_gone")
        assert cur.description is not None
        assert cur.description[0].scale == 9


@pytest.mark.parametrize(
    "sql",
    [
        "drop schema if exists missing_db.s_none",
        "drop table if exists missing_db.s_none.t_none",
    ],
)
def test_drop_if_exists_missing_database_rejected(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str) -> None:
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc:
        cur.execute(sql)
    assert exc.value.errno == 2003
