from __future__ import annotations

import tempfile

import pytest
import snowflake.connector
import snowflake.connector.cursor
import snowflake.connector.errors

import fakesnow


def test_unquoted_column_fails_against_lowercase_quoted_column(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE t ("id" INT)')
    dcur.execute('INSERT INTO t VALUES (1)')

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute("SELECT id FROM t")
    assert excinfo.value.errno == 904
    assert '"ID"' in str(excinfo.value)

    dcur.execute('SELECT "id" FROM t')
    assert dcur.fetchall() == [{"id": 1}]


def test_quoted_lowercase_column_fails_against_unquoted_column(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute("CREATE TABLE t (id INT)")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute('SELECT "id" FROM t')
    assert excinfo.value.errno == 904


def test_unquoted_table_fails_against_lowercase_quoted_table(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute('CREATE TABLE "customers" (id INT)')
    cur.execute('INSERT INTO "customers" VALUES (42)')

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("SELECT * FROM customers")
    assert excinfo.value.errno == 2003

    cur.execute('SELECT id FROM "customers"')
    assert cur.fetchall() == [(42,)]


def test_quoted_uppercase_matches_unquoted(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE "CUSTOMERS" ("ID" INT)')
    dcur.execute("INSERT INTO customers VALUES (7)")

    dcur.execute("SELECT id FROM customers")
    assert dcur.fetchall() == [{"ID": 7}]


def test_coexisting_case_differing_columns(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE t ("id" INT, id INT)')
    dcur.execute('INSERT INTO t ("id", id) VALUES (1, 2)')

    dcur.execute('SELECT "id", id FROM t')
    assert dcur.fetchall() == [{"id": 1, "ID": 2}]
    assert dcur.description is not None
    assert [col.name for col in dcur.description] == ["id", "ID"]


def test_coexisting_case_differing_tables(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute('CREATE TABLE "customers" (v INT)')
    cur.execute("CREATE TABLE customers (v INT)")
    cur.execute('INSERT INTO "customers" VALUES (1)')
    cur.execute("INSERT INTO customers VALUES (2)")

    cur.execute('SELECT v FROM "customers"')
    assert cur.fetchall() == [(1,)]
    cur.execute("SELECT v FROM customers")
    assert cur.fetchall() == [(2,)]


def test_cte_and_alias_case_sensitivity(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute('WITH "my_cte" AS (SELECT 1 AS "val") SELECT * FROM my_cte')
    assert excinfo.value.errno == 2003

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute('WITH "my_cte" AS (SELECT 1 AS "val") SELECT val FROM "my_cte"')
    assert excinfo.value.errno == 904

    dcur.execute('WITH "my_cte" AS (SELECT 1 AS "val") SELECT "val" FROM "my_cte"')
    assert dcur.fetchall() == [{"val": 1}]


def test_order_by_and_using_case_sensitivity(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute('SELECT 1 AS "a" ORDER BY a')
    assert excinfo.value.errno == 904

    cur.execute('CREATE TABLE t1 ("id" INT, v INT)')
    cur.execute('CREATE TABLE t2 ("id" INT, w INT)')
    cur.execute('INSERT INTO t1 VALUES (1, 10)')
    cur.execute('INSERT INTO t2 VALUES (1, 20)')

    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        cur.execute("SELECT * FROM t1 JOIN t2 USING (id)")

    cur.execute('SELECT "id", v, w FROM t1 JOIN t2 USING ("id")')
    assert cur.fetchall() == [(1, 10, 20)]


def test_view_preserves_case_sensitivity_and_decodes_metadata(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE "customers" ("id" INT)')
    dcur.execute('INSERT INTO "customers" VALUES (9)')
    dcur.execute('CREATE VIEW "v_customers" AS SELECT "id" FROM "customers"')

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute('SELECT id FROM "v_customers"')
    assert excinfo.value.errno == 904

    dcur.execute('SELECT "id" FROM "v_customers"')
    assert dcur.fetchall() == [{"id": 9}]

    dcur.execute("SELECT TABLE_NAME, VIEW_DEFINITION FROM INFORMATION_SCHEMA.VIEWS WHERE TABLE_NAME = 'v_customers'")
    rows = dcur.fetchall()
    assert len(rows) == 1
    assert rows[0]["TABLE_NAME"] == "v_customers"
    assert '"id"' in rows[0]["VIEW_DEFINITION"]


def test_metadata_describe_show_and_object_construct_decode_quoted_names(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE "customers" ("id" INT, "FirstName" VARCHAR(10))')
    dcur.execute('INSERT INTO "customers" VALUES (1, \'Ada\')')

    dcur.execute("SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = 'customers'")
    assert dcur.fetchall() == [{"TABLE_NAME": "customers"}]

    dcur.execute(
        "SELECT COLUMN_NAME, CHARACTER_MAXIMUM_LENGTH FROM INFORMATION_SCHEMA.COLUMNS "
        "WHERE TABLE_NAME = 'customers' ORDER BY ORDINAL_POSITION"
    )
    assert dcur.fetchall() == [
        {"COLUMN_NAME": "id", "CHARACTER_MAXIMUM_LENGTH": None},
        {"COLUMN_NAME": "FirstName", "CHARACTER_MAXIMUM_LENGTH": 10},
    ]

    dcur.execute('DESCRIBE TABLE "customers"')
    assert [r["name"] for r in dcur.fetchall()] == ["id", "FirstName"]

    dcur.execute("SHOW TABLES LIKE 'customers'")
    assert [r["name"] for r in dcur.fetchall()] == ["customers"]

    dcur.execute('SHOW COLUMNS IN TABLE "customers"')
    assert [r["column_name"] for r in dcur.fetchall()] == ["id", "FirstName"]

    dcur.execute('SELECT OBJECT_CONSTRUCT(*) AS obj FROM "customers"')
    assert dcur.fetchall() == [{"OBJ": '{"id":1,"FirstName":"Ada"}'}]


def test_unaliased_expression_over_quoted_column_decodes_header(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute('CREATE TABLE "t" ("id" INT)')
    cur.execute('INSERT INTO "t" VALUES (5)')
    cur.execute('SELECT "id" + 1 FROM "t"')
    assert cur.fetchall() == [(6,)]
    assert cur.description is not None
    assert '"id"' in cur.description[0].name


def test_quoted_database_and_schema_coexistence_on_disk() -> None:
    with (
        tempfile.TemporaryDirectory(prefix="fakesnow-case-") as db_path,
        fakesnow.patch(db_path=db_path),
        snowflake.connector.connect() as conn,
        conn.cursor() as cur,
    ):
        cur.execute('CREATE DATABASE "mydb"')
        cur.execute("CREATE DATABASE mydb")
        cur.execute('USE DATABASE "mydb"')
        cur.execute('CREATE SCHEMA "myschema"')
        cur.execute("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()")
        assert cur.fetchall() == [("mydb", "myschema")]

        cur.execute('CREATE TABLE "t" ("id" INT)')
        cur.execute('INSERT INTO "t" VALUES (100)')

        cur.execute("USE DATABASE mydb")
        cur.execute("CREATE SCHEMA myschema")
        cur.execute("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()")
        assert cur.fetchall() == [("MYDB", "MYSCHEMA")]

        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            cur.execute('SELECT "id" FROM "t"')
        assert excinfo.value.errno == 2003


def test_connection_database_and_schema_properties_decode_quoted_names(_fakesnow: None) -> None:
    with snowflake.connector.connect(database='"mydb"', schema='"myschema"') as conn:
        assert conn.database == "mydb"
        assert conn.schema == "myschema"

        with conn.cursor() as cur:
            cur.execute("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()")
            assert cur.fetchall() == [("mydb", "myschema")]

            cur.execute('CREATE SCHEMA "other_schema"')
            assert conn.schema == "other_schema"

            cur.execute('DROP SCHEMA "other_schema"')
            assert conn.schema is None

            cur.execute('CREATE DATABASE "other_db"')
            cur.execute('USE DATABASE "other_db"')
            assert conn.database == "other_db"
            assert conn.schema is None
