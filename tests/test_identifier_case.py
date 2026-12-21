from __future__ import annotations

import os
import tempfile

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import snowflake.connector
import snowflake.connector.cursor
import snowflake.connector.errors
import snowflake.connector.pandas_tools

import fakesnow
from tests.utils import dindent


def test_unquoted_column_fails_against_lowercase_quoted_column(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE t ("id" INT)')
    dcur.execute("INSERT INTO t VALUES (1)")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute("SELECT id FROM t")
    assert excinfo.value.errno == 904
    assert excinfo.value.sqlstate == "42000"

    dcur.execute('SELECT "id" FROM t')
    assert dcur.fetchall() == [{"id": 1}]


def test_quoted_lowercase_column_fails_against_unquoted_column(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute("CREATE TABLE t (id INT)")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute('SELECT "id" FROM t')
    assert excinfo.value.errno == 904
    assert excinfo.value.sqlstate == "42000"


def test_unquoted_table_fails_against_lowercase_quoted_table(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute('CREATE TABLE "customers" (id INT)')
    cur.execute('INSERT INTO "customers" VALUES (42)')

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("SELECT * FROM customers")
    assert excinfo.value.errno == 2003
    assert excinfo.value.sqlstate == "42S02"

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


def test_unquoted_cte_reference_fails_against_lowercase_quoted_cte(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute('WITH "my_cte" AS (SELECT 1 AS "val") SELECT * FROM my_cte')
    assert excinfo.value.errno == 2003
    assert excinfo.value.sqlstate == "42S02"


def test_cte_column_alias_case_sensitivity(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute('WITH "my_cte" AS (SELECT 1 AS "val") SELECT val FROM "my_cte"')
    assert excinfo.value.errno == 904
    assert excinfo.value.sqlstate == "42000"

    dcur.execute('WITH "my_cte" AS (SELECT 1 AS "val") SELECT "val" FROM "my_cte"')
    assert dcur.fetchall() == [{"val": 1}]


def test_order_by_alias_case_sensitivity(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute('SELECT 1 AS "a" ORDER BY a')
    assert excinfo.value.errno == 904
    assert excinfo.value.sqlstate == "42000"


def test_join_using_case_sensitivity(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute('CREATE TABLE t1 ("id" INT, v INT)')
    cur.execute('CREATE TABLE t2 ("id" INT, w INT)')
    cur.execute("INSERT INTO t1 VALUES (1, 10)")
    cur.execute("INSERT INTO t2 VALUES (1, 20)")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("SELECT * FROM t1 JOIN t2 USING (id)")
    assert excinfo.value.errno == 2004
    assert excinfo.value.sqlstate == "42601"

    cur.execute('SELECT "id", v, w FROM t1 JOIN t2 USING ("id")')
    assert cur.fetchall() == [(1, 10, 20)]


def test_view_preserves_column_case_sensitivity(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE "customers" ("id" INT)')
    dcur.execute('INSERT INTO "customers" VALUES (9)')
    dcur.execute('CREATE VIEW "v_customers" AS SELECT "id" FROM "customers"')

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute('SELECT id FROM "v_customers"')
    assert excinfo.value.errno == 904
    assert excinfo.value.sqlstate == "42000"

    dcur.execute('SELECT "id" FROM "v_customers"')
    assert dcur.fetchall() == [{"id": 9}]


def test_info_schema_views_decodes_quoted_names_and_definition(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE "customers" ("id" INT)')
    dcur.execute('CREATE VIEW "v_customers" AS SELECT "id" FROM "customers"')

    dcur.execute("SELECT TABLE_NAME, VIEW_DEFINITION FROM INFORMATION_SCHEMA.VIEWS WHERE TABLE_NAME = 'v_customers'")
    rows = dcur.fetchall()
    assert len(rows) == 1
    assert rows[0]["TABLE_NAME"] == "v_customers"
    assert '"id"' in rows[0]["VIEW_DEFINITION"]


def test_info_schema_tables_decodes_quoted_names(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE "customers" ("id" INT, "FirstName" VARCHAR(10))')

    dcur.execute("SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_NAME = 'customers'")
    assert dcur.fetchall() == [{"TABLE_NAME": "customers"}]


def test_info_schema_columns_decodes_quoted_names(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE "customers" ("id" INT, "FirstName" VARCHAR(10))')

    dcur.execute(
        "SELECT COLUMN_NAME, CHARACTER_MAXIMUM_LENGTH FROM INFORMATION_SCHEMA.COLUMNS "
        "WHERE TABLE_NAME = 'customers' ORDER BY ORDINAL_POSITION"
    )
    assert dcur.fetchall() == [
        {"COLUMN_NAME": "id", "CHARACTER_MAXIMUM_LENGTH": None},
        {"COLUMN_NAME": "FirstName", "CHARACTER_MAXIMUM_LENGTH": 10},
    ]


def test_describe_table_decodes_quoted_names(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE "customers" ("id" INT, "FirstName" VARCHAR(10))')

    dcur.execute('DESCRIBE TABLE "customers"')
    assert [r["name"] for r in dcur.fetchall()] == ["id", "FirstName"]


def test_show_tables_decodes_quoted_names(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE "customers" ("id" INT, "FirstName" VARCHAR(10))')

    dcur.execute("SHOW TABLES LIKE 'customers'")
    assert [r["name"] for r in dcur.fetchall()] == ["customers"]


def test_show_columns_decodes_quoted_names(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE "customers" ("id" INT, "FirstName" VARCHAR(10))')

    dcur.execute('SHOW COLUMNS IN TABLE "customers"')
    assert [r["column_name"] for r in dcur.fetchall()] == ["id", "FirstName"]


def test_object_construct_star_decodes_quoted_column_keys(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE "customers" ("FirstName" VARCHAR(10), "id" INT)')
    dcur.execute("""INSERT INTO "customers" VALUES ('Ada', 1)""")

    dcur.execute('SELECT OBJECT_CONSTRUCT(*) AS obj FROM "customers"')
    assert dindent(dcur.fetchall()) == [
        {
            "OBJ": '{\n  "FirstName": "Ada",\n  "id": 1\n}',
        }
    ]


def test_unaliased_expression_over_quoted_column_decodes_header(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute('CREATE TABLE "t" ("id" INT)')
    cur.execute('INSERT INTO "t" VALUES (5)')
    cur.execute('SELECT "id" + 1 FROM "t"')
    assert cur.fetchall() == [(6,)]
    assert cur.description is not None
    header = cur.description[0].name
    assert header.isascii()
    assert "id" in header.lower()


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

            cur.execute('CREATE DATABASE "other_db"')
            cur.execute('USE DATABASE "other_db"')
            assert conn.database == "other_db"


def test_drop_current_quoted_schema_falls_back_to_public(_fakesnow: None) -> None:
    with snowflake.connector.connect(database='"mydb"', schema='"myschema"') as conn, conn.cursor() as cur:
        cur.execute('DROP SCHEMA "myschema"')
        assert conn.schema == "PUBLIC"


def test_show_primary_keys_on_quoted_lowercase_table(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE "orders" ("order_id" INT PRIMARY KEY, "total" INT)')
    dcur.execute('SHOW PRIMARY KEYS IN TABLE "orders"')
    rows = dcur.fetchall()
    assert len(rows) == 1
    assert rows[0]["table_name"] == "orders"
    assert rows[0]["column_name"] == "order_id"
    assert rows[0]["constraint_name"].isascii()


def test_alter_table_quoted_lowercase_columns_and_rename(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE "items" ("a" INT)')
    dcur.execute('INSERT INTO "items" VALUES (1)')

    dcur.execute('ALTER TABLE "items" ADD COLUMN "b" VARCHAR')
    dcur.execute('ALTER TABLE "items" RENAME COLUMN "a" TO "id"')
    dcur.execute('ALTER TABLE "items" RENAME TO "renamed_items"')

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute('SELECT id FROM "renamed_items"')
    assert excinfo.value.errno == 904
    assert excinfo.value.sqlstate == "42000"

    dcur.execute('SELECT "id", "b" FROM "renamed_items"')
    assert dcur.fetchall() == [{"id": 1, "b": None}]


def test_merge_into_quoted_lowercase_tables_and_columns(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE "target" ("id" INT, "val" VARCHAR)')
    dcur.execute('CREATE TABLE "source" ("id" INT, "val" VARCHAR)')
    dcur.execute("""INSERT INTO "target" VALUES (1, 'old'), (2, 'keep')""")
    dcur.execute("""INSERT INTO "source" VALUES (1, 'new'), (3, 'added')""")

    dcur.execute(
        """
        MERGE INTO "target" USING "source" ON "target"."id" = "source"."id"
        WHEN MATCHED THEN UPDATE SET "target"."val" = "source"."val"
        WHEN NOT MATCHED THEN INSERT ("id", "val") VALUES ("source"."id", "source"."val")
        """
    )
    assert dcur.fetchall() == [{"number of rows inserted": 1, "number of rows updated": 1}]

    dcur.execute('SELECT "id", "val" FROM "target" ORDER BY "id"')
    assert dcur.fetchall() == [
        {"id": 1, "val": "new"},
        {"id": 2, "val": "keep"},
        {"id": 3, "val": "added"},
    ]


def test_copy_into_quoted_table_match_by_column_name_and_load_history(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE "events" ("id" INT, "Label" VARCHAR)')
    table = pa.table({"id": [1, 2], "Label": ["a", "b"], "ID": [99, 100]})

    with tempfile.TemporaryDirectory() as tmpdir:
        parquet_path = os.path.join(tmpdir, "events.parquet")
        pq.write_table(table, parquet_path)

        dcur.execute(f"PUT 'file://{parquet_path}' @%\"events\" AUTO_COMPRESS=FALSE")
        dcur.execute(
            """
            COPY INTO "events"
            FROM @%"events"
            FILE_FORMAT = (TYPE = PARQUET)
            MATCH_BY_COLUMN_NAME = CASE_SENSITIVE
            """
        )

    dcur.execute('SELECT "id", "Label" FROM "events" ORDER BY "id"')
    assert dcur.fetchall() == [{"id": 1, "Label": "a"}, {"id": 2, "Label": "b"}]

    dcur.execute("SELECT TABLE_NAME FROM INFORMATION_SCHEMA.LOAD_HISTORY WHERE TABLE_NAME = 'events'")
    assert dcur.fetchall() == [{"TABLE_NAME": "events"}]


def test_autoincrement_on_quoted_table_with_spaces(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE "my items" ("id" INT AUTOINCREMENT, "name" VARCHAR)')
    dcur.execute("""INSERT INTO "my items" ("name") VALUES ('first'), ('second')""")

    dcur.execute('SELECT "id", "name" FROM "my items" ORDER BY "id"')
    assert dcur.fetchall() == [{"id": 1, "name": "first"}, {"id": 2, "name": "second"}]


def test_duplicate_temp_table_error_decodes_quoted_name(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute('CREATE TEMP TABLE "my_tmp" ("id" INT)')
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute('CREATE TEMP TABLE "my_tmp" ("id" INT)')
    assert excinfo.value.errno == 2002
    assert excinfo.value.sqlstate == "42710"
    assert "my_tmp" in str(excinfo.value)


def test_comment_on_missing_quoted_table_error_decodes_name(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("""COMMENT ON TABLE "missing_tbl" IS 'note'""")
    assert excinfo.value.errno == 2003
    assert excinfo.value.sqlstate == "42S02"
    assert "missing_tbl" in str(excinfo.value)


@pytest.mark.parametrize(
    "dml",
    [
        "INSERT INTO t (id) VALUES (1)",
        "UPDATE t SET id = 2",
        "DELETE FROM t WHERE id = 1",
    ],
)
def test_dml_column_case_mismatch_raises_904(
    cur: snowflake.connector.cursor.SnowflakeCursor,
    dml: str,
) -> None:
    cur.execute('CREATE TABLE t ("id" INT)')
    cur.execute('INSERT INTO t ("id") VALUES (1)')
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute(dml)
    assert excinfo.value.errno == 904
    assert excinfo.value.sqlstate == "42000"


def test_use_schema_main_rejects_duckdb_builtin_main(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("USE SCHEMA main")
    assert excinfo.value.errno == 2043
    assert excinfo.value.sqlstate == "02000"


def test_quoted_lowercase_main_schema_works_alongside_duckdb_builtin_main(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute('CREATE SCHEMA "main"')
    cur.execute('USE SCHEMA "main"')
    cur.execute("SELECT CURRENT_SCHEMA()")
    assert cur.fetchall() == [("main",)]


def test_connect_schema_main_does_not_bind_to_duckdb_builtin_main(_fakesnow_no_auto_create: None) -> None:
    with snowflake.connector.connect() as conn, conn.cursor() as cur:
        cur.execute("CREATE DATABASE db1")

    with (
        snowflake.connector.connect(database="db1", schema="main") as conn,
        conn.cursor() as cur,
    ):
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            cur.execute("CREATE TABLE t (id INT)")
        assert excinfo.value.errno == 90106


def test_public_search_path_fallback_skips_miscased_table_in_current_schema(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute("CREATE TABLE PUBLIC.t (v INT)")
    cur.execute("INSERT INTO PUBLIC.t VALUES (2)")
    cur.execute('CREATE TABLE "t" (v INT)')
    cur.execute('INSERT INTO "t" VALUES (1)')

    cur.execute("SELECT v FROM t")
    assert cur.fetchall() == [(2,)]

    cur.execute('SELECT v FROM "t"')
    assert cur.fetchall() == [(1,)]


def test_temp_table_shadowing_respects_identifier_case(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute("CREATE TABLE t (id INT)")
    cur.execute("INSERT INTO t VALUES (1)")
    cur.execute('CREATE TABLE "t" ("id" INT)')
    cur.execute('INSERT INTO "t" VALUES (2)')

    cur.execute('CREATE TEMP TABLE "t" ("id" INT)')
    cur.execute('INSERT INTO "t" VALUES (20)')

    # Lowercase temp "t" shadows permanent "t" without shadowing uppercase T.
    cur.execute("SELECT id FROM t")
    assert cur.fetchall() == [(1,)]
    cur.execute('SELECT "id" FROM "t"')
    assert cur.fetchall() == [(20,)]

    # Column case follows the resolved table.
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute('SELECT id FROM "t"')
    assert excinfo.value.errno == 904


@pytest.mark.parametrize(
    "sql",
    [
        'SELECT * FROM "information_schema".tables',
        'SELECT * FROM information_schema."tables"',
    ],
)
def test_information_schema_quoted_lowercase_rejected(
    cur: snowflake.connector.cursor.SnowflakeCursor,
    sql: str,
) -> None:
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute(sql)
    assert excinfo.value.errno == 2003


def test_table_alias_column_qualifier_case_sensitivity(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE "foo" ("id" INT)')
    dcur.execute('INSERT INTO "foo" VALUES (5)')

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute('SELECT a."id" FROM "foo" AS "a"')
    assert excinfo.value.errno == 904
    assert excinfo.value.sqlstate == "42000"

    dcur.execute('SELECT "a"."id" FROM "foo" AS "a"')
    assert dcur.fetchall() == [{"id": 5}]


def test_table_alias_qualified_star_case_sensitivity(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE "foo" ("id" INT)')
    dcur.execute('INSERT INTO "foo" VALUES (5)')

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute('SELECT a.* FROM "foo" AS "a"')
    assert excinfo.value.errno == 2001
    assert excinfo.value.sqlstate == "02000"

    dcur.execute('SELECT "a".* FROM "foo" AS "a"')
    assert dcur.fetchall() == [{"id": 5}]


def test_server_login_preserves_quoted_lowercase_database_and_schema(server: dict) -> None:
    with snowflake.connector.connect(**server, database='"mydb"', schema='"myschema"') as conn:
        assert conn.database == "mydb"
        assert conn.schema == "myschema"
        with conn.cursor() as cur:
            cur.execute("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()")
            assert cur.fetchall() == [("mydb", "myschema")]


def test_connect_quoted_lowercase_schema_does_not_bind_to_uppercase(_fakesnow_no_auto_create: None) -> None:
    with snowflake.connector.connect() as conn, conn.cursor() as cur:
        cur.execute("CREATE DATABASE db1")
        cur.execute("CREATE SCHEMA db1.my_s")

    with snowflake.connector.connect(database="db1", schema='"my_s"') as conn, conn.cursor() as cur:
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            cur.execute("CREATE TABLE t (id INT)")
        assert excinfo.value.errno == 90106


def test_write_pandas_quote_identifiers_true_preserves_lowercase(
    conn: snowflake.connector.SnowflakeConnection,
) -> None:
    df = pd.DataFrame({"id": [1], "name": ["Ada"]})
    snowflake.connector.pandas_tools.write_pandas(conn, df, "customers", auto_create_table=True, quote_identifiers=True)

    with conn.cursor(snowflake.connector.cursor.DictCursor) as dcur:
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            dcur.execute("SELECT * FROM customers")
        assert excinfo.value.errno == 2003

        dcur.execute('SELECT "id", "name" FROM "customers"')
        assert dcur.fetchall() == [{"id": 1, "name": "Ada"}]


def test_write_pandas_quote_identifiers_false_uppercases_names(
    conn: snowflake.connector.SnowflakeConnection,
) -> None:
    df = pd.DataFrame({"id": [1], "name": ["Ada"]})
    snowflake.connector.pandas_tools.write_pandas(
        conn, df, "customers", auto_create_table=True, quote_identifiers=False
    )

    with conn.cursor(snowflake.connector.cursor.DictCursor) as dcur:
        dcur.execute("SELECT id, name FROM customers")
        assert dcur.fetchall() == [{"ID": 1, "NAME": "Ada"}]


def test_non_ascii_case_differing_identifiers_stay_distinct(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE t ("café" INT, "CAFÉ" INT)')
    dcur.execute('INSERT INTO t ("café", "CAFÉ") VALUES (1, 2)')

    dcur.execute('SELECT "café", "CAFÉ" FROM t')
    assert dcur.fetchall() == [{"café": 1, "CAFÉ": 2}]


def test_use_schema_case_mismatch_rejected(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute('CREATE SCHEMA "lower_s"')
    cur.execute("USE SCHEMA schema1")
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("USE SCHEMA lower_s")
    assert excinfo.value.errno == 2043
    assert excinfo.value.sqlstate == "02000"


def test_use_database_does_not_bind_to_quoted_lowercase_public(
    conn: snowflake.connector.SnowflakeConnection,
) -> None:
    with conn.cursor() as cur:
        cur.execute("CREATE DATABASE db2")
        cur.execute("DROP SCHEMA db2.PUBLIC")
        cur.execute('CREATE SCHEMA db2."public"')
        cur.execute("USE SCHEMA db1.schema1")

        cur.execute("USE DATABASE db2")
        assert conn.database == "DB2"
        assert cur.execute("SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()").fetchall() == [("DB2", None)]


def test_quoted_lowercase_sequence_nextval(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE SEQUENCE "my_seq" START = 10 INCREMENT = 2')
    dcur.execute('SELECT "my_seq".nextval')
    assert dcur.fetchall() == [{"NEXTVAL": 10}]

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute("SELECT my_seq.nextval")
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (904, "42000")


def test_quoted_lowercase_ctas_select_star(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE "src" ("id" INT, "name" VARCHAR)')
    dcur.execute("""INSERT INTO "src" VALUES (1, 'Ada')""")
    dcur.execute('CREATE TABLE "dst" ("a" INT, "b" VARCHAR) AS SELECT * FROM "src"')

    dcur.execute('SELECT "a", "b" FROM "dst"')
    assert dcur.fetchall() == [{"a": 1, "b": "Ada"}]


def test_show_indexes_in_quoted_lowercase_table(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE "orders" ("id" INT)')
    dcur.execute('SHOW INDEXES IN TABLE "orders"')
    assert dcur.fetchall() == []

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute("SHOW INDEXES IN TABLE orders")
    assert excinfo.value.errno == 2003


def test_copy_into_parquet_single_variant_with_lowercase_columns(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute('CREATE TABLE "events" ("payload" VARIANT)')
    table = pa.table({"event_id": [1], "label": ["click"]})

    with tempfile.TemporaryDirectory() as tmpdir:
        parquet_path = os.path.join(tmpdir, "events.parquet")
        pq.write_table(table, parquet_path)

        dcur.execute(f"PUT 'file://{parquet_path}' @%\"events\" AUTO_COMPRESS=FALSE")
        dcur.execute('COPY INTO "events" FROM @%"events" FILE_FORMAT = (TYPE = PARQUET)')

    dcur.execute('SELECT "payload":event_id::INT AS id, "payload":label::VARCHAR AS label FROM "events"')
    assert dcur.fetchall() == [{"ID": 1, "LABEL": "click"}]


def test_identifier_max_length_255_allowed(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    name = "a" * 255
    cur.execute(f"CREATE SCHEMA {name}")
    cur.execute(f"CREATE TABLE {name}.{name} ({name} INT)")
    assert cur.execute(f"SELECT {name} FROM {name}.{name}").fetchall() == []


@pytest.mark.parametrize(
    ("setup_sql", "sql", "expected_name"),
    [
        (None, f"CREATE SCHEMA {'s' * 256}", "S" * 256),
        (None, f'CREATE TABLE "{"qB" * 128}" (a INT)', "qB" * 128),
        (None, f"CREATE TAG {'s' * 256}.short_tag", "S" * 256),
        (None, f"WITH {'w' * 256} AS (SELECT 1) SELECT 1", "W" * 256),
        ("CREATE TABLE t_short (a INT)", f"ALTER TABLE t_short RENAME TO {'t' * 256}", "T" * 256),
        (f"CREATE TABLE t_ok ({'c' * 256} INT)", f"SELECT {'c' * 256} FROM t_ok", "C" * 256),
        (f"CREATE TABLE t_ins ({'c' * 256} INT)", f"INSERT INTO t_ins ({'c' * 256}) VALUES (1)", "C" * 256),
        (
            f"CREATE TABLE t_join ({'c' * 256} INT)",
            f"SELECT * FROM t_join JOIN t_join AS t_r USING ({'c' * 256})",
            "C" * 256,
        ),
    ],
)
def test_identifier_exceeding_255_chars_rejected(
    cur: snowflake.connector.cursor.SnowflakeCursor,
    setup_sql: str | None,
    sql: str,
    expected_name: str,
) -> None:
    if setup_sql is not None:
        cur.execute(setup_sql)
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute(sql)
    assert excinfo.value.errno == 2068
    assert excinfo.value.sqlstate == "42601"
    assert f"Object name '{expected_name}' exceeds maximum length limit of 255 characters." in str(excinfo.value)


def test_single_part_dynamic_identifier_exceeding_255_chars_rejected(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    name = "t" * 256
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute(f"SELECT * FROM IDENTIFIER('{name}')")
    assert excinfo.value.errno == 904
    assert excinfo.value.sqlstate == "42000"
    assert f"invalid identifier ''{name}''" in str(excinfo.value)


def test_rejected_create_tag_does_not_commit_transaction(
    conn: snowflake.connector.SnowflakeConnection,
) -> None:
    conn.autocommit(False)
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE t_tx (a INT)")
        conn.commit()
        cur.execute("INSERT INTO t_tx VALUES (1)")
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            cur.execute(f"CREATE TAG {'s' * 256}.short_tag")
        assert excinfo.value.errno == 2068
        conn.rollback()
        assert cur.execute("SELECT COUNT(*) FROM t_tx").fetchall() == [(0,)]


def test_alter_table_add_column_exceeding_255_chars_allowed(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    col = "d" * 256
    cur.execute("CREATE TABLE t_add (a INT)")
    cur.execute(f"ALTER TABLE t_add ADD COLUMN {col} INT")
    rows = cur.execute("DESCRIBE TABLE t_add").fetchall()
    assert [row[0] for row in rows] == ["A", col.upper()]


def test_aliases_exceeding_255_chars_allowed(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    alias = "x" * 256
    assert cur.execute(f"SELECT 1 AS {alias}").fetchall() == [(1,)]
    assert cur.description is not None
    assert cur.description[0].name == alias.upper()

    cur.execute("CREATE TABLE t_alias (a INT)")
    assert cur.execute(f"SELECT 1 FROM t_alias AS {'a' * 256}").fetchall() == []
