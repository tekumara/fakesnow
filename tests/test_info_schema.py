# ruff: noqa: E501

from datetime import datetime

import pytest
import pytz
import snowflake.connector
import snowflake.connector.cursor
import snowflake.connector.errors
from dirty_equals import IsDatetime
from snowflake.connector.cursor import ResultMetadata

import fakesnow
from tests.matchers import IsResultMetadata


def test_info_schema_table_comments(cur: snowflake.connector.cursor.SnowflakeCursor):
    def read_comment() -> str:
        cur.execute(
            """SELECT COALESCE(COMMENT, '') FROM INFORMATION_SCHEMA.TABLES
                    WHERE TABLE_NAME = 'INGREDIENTS' AND TABLE_SCHEMA = 'SCHEMA1' LIMIT 1"""
        )
        return cur.fetchall()[0][0]

    cur.execute("CREATE TABLE ingredients (id int) COMMENT = 'cheese'")
    assert read_comment() == "cheese"
    cur.execute("COMMENT ON TABLE ingredients IS 'pepperoni'")
    assert read_comment() == "pepperoni"
    cur.execute("COMMENT IF EXISTS ON TABLE schema1.ingredients IS 'mushrooms'")
    assert read_comment() == "mushrooms"
    cur.execute("ALTER TABLE ingredients SET comment = 'pineapple'")
    assert read_comment() == "pineapple"


def test_info_schema_table_comment_dollar_quoted_and_apostrophe(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute("CREATE TABLE quoted_comments (id INT) COMMENT = 'it''s initial'")
    cur.execute("SELECT comment FROM information_schema.tables WHERE table_name = 'QUOTED_COMMENTS'")
    assert cur.fetchall() == [("it's initial",)]

    cur.execute("COMMENT ON TABLE quoted_comments IS $$dollar's comment$$")
    cur.execute("SELECT comment FROM information_schema.tables WHERE table_name = 'QUOTED_COMMENTS'")
    assert cur.fetchall() == [("dollar's comment",)]


def test_comment_on_nonexistent_table_errors(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("COMMENT ON TABLE does_not_exist IS 'nope'")
    assert excinfo.value.errno == 2003
    assert excinfo.value.sqlstate == "42S02"


def test_comment_if_exists_on_nonexistent_table_succeeds(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("COMMENT IF EXISTS ON TABLE does_not_exist IS 'ignored'")
    assert cur.fetchall() == [("Statement executed successfully.",)]


def test_create_table_if_not_exists_preserves_comment(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("CREATE TABLE keep_comment (id INT) COMMENT = 'original'")
    cur.execute("CREATE TABLE IF NOT EXISTS keep_comment (id INT) COMMENT = 'ignored'")
    cur.execute("SELECT comment FROM information_schema.tables WHERE table_name = 'KEEP_COMMENT'")
    assert cur.fetchall() == [("original",)]


def test_create_or_replace_table_clears_previous_comment(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("CREATE TABLE replace_comment (id INT) COMMENT = 'old'")
    cur.execute("CREATE OR REPLACE TABLE replace_comment (id INT)")
    cur.execute("SELECT comment FROM information_schema.tables WHERE table_name = 'REPLACE_COMMENT'")
    assert cur.fetchall() == [(None,)]


@pytest.mark.parametrize("kind", ["", "TEMP"], ids=["permanent", "temporary"])
def test_info_schema_table_comment_empty_string(cur: snowflake.connector.cursor.SnowflakeCursor, kind: str) -> None:
    cur.execute(f"CREATE {kind} TABLE empty_comment (id INT) COMMENT = ''")
    cur.execute("SELECT comment FROM information_schema.tables WHERE table_name = 'EMPTY_COMMENT'")
    assert cur.fetchall() == [("",)]

    cur.execute("COMMENT ON TABLE empty_comment IS 'non-empty'")
    cur.execute("COMMENT ON TABLE empty_comment IS ''")
    cur.execute("SELECT comment FROM information_schema.tables WHERE table_name = 'EMPTY_COMMENT'")
    assert cur.fetchall() == [("",)]


def test_alter_permanent_table_rename_preserves_comment(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("CREATE TABLE before_comment (id INT) COMMENT = 'kept'")
    cur.execute("ALTER TABLE before_comment RENAME TO after_comment")
    cur.execute("SELECT table_name, comment FROM information_schema.tables WHERE table_name = 'AFTER_COMMENT'")
    assert cur.fetchall() == [("AFTER_COMMENT", "kept")]


def test_alter_permanent_table_rename_preserves_text_lengths(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("CREATE TABLE before_len (name VARCHAR(17))")
    cur.execute("ALTER TABLE before_len RENAME TO after_len")
    cur.execute(
        """
        SELECT character_maximum_length, character_octet_length
        FROM information_schema.columns
        WHERE table_name = 'AFTER_LEN' AND column_name = 'NAME'
        """
    )
    assert cur.fetchall() == [(17, 68)]


@pytest.mark.parametrize(
    "sql",
    [
        "COMMENT ON TABLE pub_only IS 'c1'",
        "ALTER TABLE pub_only SET COMMENT = 'c2'",
        "ALTER TABLE pub_only ADD COLUMN note VARCHAR(12)",
    ],
    ids=["comment-on-table", "alter-set-comment", "alter-add-column"],
)
def test_unqualified_table_ddl_does_not_fall_back_to_public(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str
) -> None:
    cur.execute("CREATE TABLE db1.public.pub_only (id INT)")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute(sql)
    assert excinfo.value.errno == 2003
    assert excinfo.value.sqlstate == "42S02"


def test_qualified_public_table_ddl_records_metadata_in_public(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("CREATE TABLE db1.public.pub_target (id INT)")

    cur.execute("COMMENT ON TABLE public.pub_target IS 'in public'")
    cur.execute("ALTER TABLE public.pub_target ADD COLUMN note VARCHAR(12)")

    cur.execute(
        "SELECT comment FROM information_schema.tables WHERE table_schema = 'PUBLIC' AND table_name = 'PUB_TARGET'"
    )
    assert cur.fetchall() == [("in public",)]

    cur.execute(
        """
        SELECT character_maximum_length, character_octet_length
        FROM information_schema.columns
        WHERE table_schema = 'PUBLIC' AND table_name = 'PUB_TARGET' AND column_name = 'NOTE'
        """
    )
    assert cur.fetchall() == [(12, 48)]


def test_info_schema_columns_describe(cur: snowflake.connector.cursor.SnowflakeCursor):
    # test we can handle the column types returned from the info schema, which are created by duckdb
    # and so don't go through our transforms
    cur.execute("select column_name, ordinal_position from information_schema.columns")
    # fmt: off
    expected_metadata = [
        IsResultMetadata(name='COLUMN_NAME', type_code=2, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='ORDINAL_POSITION', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True)
    ]
    # fmt: on

    assert cur.description == expected_metadata


def test_describe_view_columns(dcur: snowflake.connector.cursor.DictCursor):
    cols = [
        "name",
        "type",
        "kind",
        "null?",
        "default",
        "primary key",
        "unique key",
        "check",
        "expression",
        "comment",
        "policy name",
        "privacy domain",
    ]
    dcur.execute("describe view information_schema.columns")
    result: list[dict] = dcur.fetchall()
    assert list(result[0].keys()) == cols
    names = [r["name"] for r in result]
    # should contain snowflake-specific columns
    assert "COMMENT" in names


def test_describe_view_column_metadata(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("describe view information_schema.columns")
    assert dcur.description is not None
    # TODO: check privacy domain when its type is supported: https://github.com/tekumara/fakesnow/issues/26
    # fmt: off
    assert dcur.description[:11] == [
        ResultMetadata(name='name', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='type', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='kind', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='null?', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='default', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='primary key', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='unique key', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='check', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='expression', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='comment', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='policy name', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True),
    ]
    # fmt: on


def test_info_schema_columns(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("CREATE TABLE foo (id INTEGER, name VARCHAR)")
    dcur.execute("CREATE DATABASE db2")
    # should not be returned
    dcur.execute("CREATE SCHEMA db2.schema2")
    dcur.execute("CREATE TABLE db2.schema2.bar (id INTEGER)")

    dcur.execute("USE SCHEMA db1.schema1")
    dcur.execute(
        "SELECT table_catalog, table_schema, table_name, column_name FROM information_schema.columns where column_name = 'ID'"
    )

    assert dcur.fetchall() == [
        {
            "TABLE_CATALOG": "DB1",
            "TABLE_SCHEMA": "SCHEMA1",
            "TABLE_NAME": "FOO",
            "COLUMN_NAME": "ID",
        }
    ]


def test_info_schema_columns_numeric(cur: snowflake.connector.cursor.SnowflakeCursor):
    # see https://docs.snowflake.com/en/sql-reference/data-types-numeric
    cur.execute(
        """
        create or replace table example (
            XBOOLEAN BOOLEAN, XDOUBLE DOUBLE, XFLOAT FLOAT, XNUMBER82 NUMBER(8,2), XNUMBER NUMBER, XDECIMAL DECIMAL, XNUMERIC NUMERIC,
            XINT INT, XINTEGER INTEGER, XBIGINT BIGINT, XSMALLINT SMALLINT, XTINYINT TINYINT, XBYTEINT BYTEINT
        )
        """
    )

    cur.execute(
        """
        select column_name,data_type,numeric_precision,numeric_precision_radix,numeric_scale
        from information_schema.columns where table_name = 'EXAMPLE' order by ordinal_position
        """
    )

    assert cur.fetchall() == [
        ("XBOOLEAN", "BOOLEAN", None, None, None),
        ("XDOUBLE", "FLOAT", None, None, None),
        ("XFLOAT", "FLOAT", None, None, None),
        ("XNUMBER82", "NUMBER", 8, 10, 2),
        ("XNUMBER", "NUMBER", 38, 10, 0),
        ("XDECIMAL", "NUMBER", 38, 10, 0),
        ("XNUMERIC", "NUMBER", 38, 10, 0),
        ("XINT", "NUMBER", 38, 10, 0),
        ("XINTEGER", "NUMBER", 38, 10, 0),
        ("XBIGINT", "NUMBER", 38, 10, 0),
        ("XSMALLINT", "NUMBER", 38, 10, 0),
        ("XTINYINT", "NUMBER", 38, 10, 0),
        ("XBYTEINT", "NUMBER", 38, 10, 0),
    ]


def test_info_schema_columns_other(cur: snowflake.connector.cursor.SnowflakeCursor):
    # see https://docs.snowflake.com/en/sql-reference/data-types-datetime
    cur.execute(
        """
        create or replace table example (
            XTIMESTAMP TIMESTAMP, XTIMESTAMP_NTZ TIMESTAMP_NTZ, XTIMESTAMP_NTZ9 TIMESTAMP_NTZ(9), XTIMESTAMP_TZ TIMESTAMP_TZ, XDATE DATE, XTIME TIME,
            XBINARY BINARY, /* XARRAY ARRAY, XOBJECT OBJECT */ XVARIANT VARIANT
        )
        """
    )

    cur.execute(
        """
        select column_name,data_type
        from information_schema.columns where table_name = 'EXAMPLE' order by ordinal_position
        """
    )

    assert cur.fetchall() == [
        ("XTIMESTAMP", "TIMESTAMP_NTZ"),
        ("XTIMESTAMP_NTZ", "TIMESTAMP_NTZ"),
        ("XTIMESTAMP_NTZ9", "TIMESTAMP_NTZ"),
        ("XTIMESTAMP_TZ", "TIMESTAMP_TZ"),
        ("XDATE", "DATE"),
        ("XTIME", "TIME"),
        ("XBINARY", "BINARY"),
        # TODO: support these types https://github.com/tekumara/fakesnow/issues/27
        # ("XARRAY", "ARRAY"),
        # ("XOBJECT", "OBJECT"),
        ("XVARIANT", "VARIANT"),
    ]


def test_info_schema_columns_binary_length(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table t_bin (b18 binary(18), vb16 varbinary(16))")
    cur.execute(
        """
        select column_name, data_type, character_maximum_length, character_octet_length
        from information_schema.columns where table_name = 'T_BIN' order by ordinal_position
        """
    )
    assert cur.fetchall() == [
        ("B18", "BINARY", None, None),
        ("VB16", "BINARY", None, None),
    ]


@pytest.mark.parametrize("kind", ["", "TEMPORARY"], ids=["permanent", "temporary"])
def test_info_schema_columns_datetime_precision(cur: snowflake.connector.cursor.SnowflakeCursor, kind: str) -> None:
    cur.execute(
        f"create {kind} table t_dt_prec "
        "(id int, t0 time(0), ts3 timestamp_ntz(3), ltz3 timestamp_ltz(3), tz6 timestamp_tz(6), ts_def timestamp)"
    )
    cur.execute(
        "select column_name, data_type, datetime_precision "
        "from information_schema.columns where table_name = 'T_DT_PREC' order by ordinal_position"
    )
    assert cur.fetchall() == [
        ("ID", "NUMBER", None),
        ("T0", "TIME", 0),
        ("TS3", "TIMESTAMP_NTZ", 3),
        ("LTZ3", "TIMESTAMP_LTZ", 3),
        ("TZ6", "TIMESTAMP_TZ", 6),
        ("TS_DEF", "TIMESTAMP_NTZ", 9),
    ]


def test_info_schema_columns_text(cur: snowflake.connector.cursor.SnowflakeCursor):
    # see https://docs.snowflake.com/en/sql-reference/data-types-text
    cur.execute(
        """
        create or replace table example (
            XVARCHAR20 VARCHAR(20), XVARCHAR VARCHAR, XTEXT TEXT
        )
        """
    )

    cur.execute(
        """
        select column_name,data_type,character_maximum_length,character_octet_length
        from information_schema.columns where table_name = 'EXAMPLE' order by ordinal_position
        """
    )

    assert cur.fetchall() == [
        ("XVARCHAR20", "TEXT", 20, 80),
        ("XVARCHAR", "TEXT", 16777216, 67108864),
        ("XTEXT", "TEXT", 16777216, 67108864),
    ]


def test_info_schema_columns_text_after_alter(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("CREATE TABLE alter_text (id INT, note VARCHAR(10))")
    cur.execute("ALTER TABLE alter_text ADD COLUMN tag VARCHAR(12)")
    cur.execute("ALTER TABLE alter_text ALTER COLUMN note SET DATA TYPE VARCHAR(50)")

    cur.execute(
        """
        SELECT column_name, character_maximum_length, character_octet_length
        FROM information_schema.columns
        WHERE table_name = 'ALTER_TEXT' AND data_type = 'TEXT'
        ORDER BY ordinal_position
        """
    )
    assert cur.fetchall() == [("NOTE", 50, 200), ("TAG", 12, 48)]


def test_info_schema_columns_text_ctas(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute(
        """
        CREATE TABLE ctas_text AS (
            SELECT
                CAST(c1 AS TEXT) AS k,
                CAST(c2 AS TEXT(10)) AS v,
                CAST(c1 AS TEXT) || '-' || CAST(c1 AS TEXT) AS combined
            FROM (VALUES (1, 2)) AS t(c1, c2)
        )
        """
    )
    cur.execute(
        """
        SELECT column_name, character_maximum_length, character_octet_length
        FROM information_schema.columns
        WHERE table_name = 'CTAS_TEXT'
        ORDER BY ordinal_position
        """
    )
    assert cur.fetchall() == [
        ("K", 16777216, 67108864),
        ("V", 10, 40),
        ("COMBINED", 16777216, 67108864),
    ]


@pytest.mark.parametrize(
    ("src_kind", "dst_kind"),
    [
        ("", ""),
        ("", "TEMP"),
        ("TEMP", ""),
        ("TEMP", "TEMP"),
    ],
    ids=["perm-to-perm", "perm-to-temp", "temp-to-perm", "temp-to-temp"],
)
def test_info_schema_columns_text_like(
    cur: snowflake.connector.cursor.SnowflakeCursor, src_kind: str, dst_kind: str
) -> None:
    cur.execute(f"CREATE {src_kind} TABLE like_src (id INT, code VARCHAR(17))")
    cur.execute(f"CREATE {dst_kind} TABLE like_dst LIKE like_src")

    cur.execute(
        """
        SELECT character_maximum_length, character_octet_length
        FROM information_schema.columns
        WHERE table_name = 'LIKE_DST' AND column_name = 'CODE'
        """
    )
    assert cur.fetchall() == [(17, 68)]


def test_info_schema_databases(dcur: snowflake.connector.cursor.DictCursor):
    # see https://docs.snowflake.com/en/sql-reference/info-schema/databases

    dcur.execute("create database db2")
    dcur.execute("select * from information_schema.databases")

    assert dcur.fetchall() == [
        {
            "DATABASE_NAME": "DB1",
            "DATABASE_OWNER": "SYSADMIN",
            "IS_TRANSIENT": "NO",
            "COMMENT": None,
            "CREATED": datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
            "LAST_ALTERED": datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
            "RETENTION_TIME": 1,
            "TYPE": "STANDARD",
        },
        {
            "DATABASE_NAME": "DB2",
            "DATABASE_OWNER": "SYSADMIN",
            "IS_TRANSIENT": "NO",
            "COMMENT": None,
            "CREATED": datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
            "LAST_ALTERED": datetime(1970, 1, 1, 0, 0, tzinfo=pytz.utc),
            "RETENTION_TIME": 1,
            "TYPE": "STANDARD",
        },
    ]


def test_info_schema_tables(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("CREATE TABLE foo (id INTEGER)")
    dcur.execute("INSERT INTO foo (id) VALUES (1)")
    dcur.execute("CREATE DATABASE db2")
    # should not be returned
    dcur.execute("CREATE SCHEMA db2.schema2")
    dcur.execute("CREATE TABLE db2.schema2.bar (name VARCHAR)")

    dcur.execute("USE SCHEMA db1.schema1")
    dcur.execute("SELECT * FROM information_schema.tables")

    assert dcur.fetchall() == [
        {
            "TABLE_CATALOG": "DB1",
            "TABLE_SCHEMA": "SCHEMA1",
            "TABLE_NAME": "FOO",
            "TABLE_OWNER": "SYSADMIN",
            "TABLE_TYPE": "BASE TABLE",
            "IS_TRANSIENT": "NO",
            "CLUSTERING_KEY": None,
            "ROW_COUNT": 1,
            "BYTES": 0,
            "RETENTION_TIME": 1,
            "SELF_REFERENCING_COLUMN_NAME": None,
            "REFERENCE_GENERATION": None,
            "USER_DEFINED_TYPE_CATALOG": None,
            "USER_DEFINED_TYPE_SCHEMA": None,
            "USER_DEFINED_TYPE_NAME": None,
            "IS_INSERTABLE_INTO": "YES",
            "IS_TYPED": "YES",
            "COMMIT_ACTION": None,
            "CREATED": IsDatetime(),
            "LAST_ALTERED": IsDatetime(),
            "LAST_DDL": IsDatetime(),
            "LAST_DDL_BY": "SYSADMIN",
            "AUTO_CLUSTERING_ON": "NO",
            "COMMENT": None,
            "IS_TEMPORARY": "NO",
            "IS_ICEBERG": "NO",
            "IS_DYNAMIC": "NO",
            "IS_IMMUTABLE": "NO",
            "IS_HYBRID": "NO",
        }
    ]


def test_info_schema_views_empty(cur: snowflake.connector.cursor.SnowflakeCursor):
    result = cur.execute("SELECT * FROM information_schema.views")
    assert result
    assert result.fetchall() == []


def test_info_schema_views(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("CREATE TABLE foo (id INTEGER, name VARCHAR)")
    dcur.execute("CREATE VIEW bar AS SELECT * FROM foo WHERE id > 5")
    dcur.execute("CREATE DATABASE db2")
    # should not be returned
    dcur.execute("CREATE SCHEMA db2.schema2")
    dcur.execute("CREATE TABLE db2.schema2.foo (id INTEGER, name VARCHAR)")
    dcur.execute("CREATE VIEW db2.schema2.baz AS SELECT * FROM db2.schema2.foo WHERE id > 5")

    dcur.execute("USE SCHEMA db1.schema1")
    dcur.execute("SELECT * FROM information_schema.views")

    assert dcur.fetchall() == [
        {
            "TABLE_CATALOG": "DB1",
            "TABLE_SCHEMA": "SCHEMA1",
            "TABLE_NAME": "BAR",
            "TABLE_OWNER": "SYSADMIN",
            "VIEW_DEFINITION": "CREATE VIEW SCHEMA1.BAR AS SELECT * FROM FOO WHERE (ID > 5);",
            "CHECK_OPTION": "NONE",
            "IS_UPDATABLE": "NO",
            "INSERTABLE_INTO": "NO",
            "IS_SECURE": "NO",
            "CREATED": datetime(1970, 1, 1, tzinfo=pytz.utc),
            "LAST_ALTERED": datetime(1970, 1, 1, tzinfo=pytz.utc),
            "LAST_DDL": datetime(1970, 1, 1, tzinfo=pytz.utc),
            "LAST_DDL_BY": "SYSADMIN",
            "COMMENT": None,
        }
    ]


def test_info_schema_schemata(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("CREATE SCHEMA db1.schema2")

    dcur.execute("USE SCHEMA db1.schema1")
    # SCHEMA1 is current, but this filter should return only SCHEMA2.
    dcur.execute("SELECT * FROM information_schema.schemata WHERE schema_name = 'SCHEMA2'")

    assert dcur.fetchall() == [
        {
            "CATALOG_NAME": "DB1",
            "SCHEMA_NAME": "SCHEMA2",
            "SCHEMA_OWNER": "SYSADMIN",
            "IS_TRANSIENT": "NO",
            "IS_MANAGED_ACCESS": "NO",
            "RETENTION_TIME": 1,
            "DEFAULT_CHARACTER_SET_CATALOG": None,
            "DEFAULT_CHARACTER_SET_SCHEMA": None,
            "DEFAULT_CHARACTER_SET_NAME": None,
            "SQL_PATH": None,
            "CREATED": IsDatetime(),
            "LAST_ALTERED": IsDatetime(),
            "COMMENT": None,
            "REPLICABLE_WITH_FAILOVER_GROUPS": "UNSET",
            "OWNER_ROLE_TYPE": "ROLE",
        }
    ]


def test_info_schema_schemata_lists_only_current_database(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE DATABASE db2")
    cur.execute("CREATE SCHEMA db2.schema3")

    cur.execute("USE SCHEMA db1.schema1")
    cur.execute(
        "SELECT catalog_name, schema_name FROM information_schema.schemata WHERE schema_name IN ('INFORMATION_SCHEMA', 'SCHEMA1', 'SCHEMA3') ORDER BY schema_name"
    )
    assert cur.fetchall() == [("DB1", "INFORMATION_SCHEMA"), ("DB1", "SCHEMA1")]


def test_type_column_is_not_null(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    for table in [
        "information_schema.databases",
        "information_schema.views",
        "information_schema.columns",
    ]:
        cur.execute(f"DESCRIBE VIEW {table}")
        result = cur.fetchall()
        data_types = [dt for (_, dt, *_) in result]
        nulls = [dt for dt in data_types if "NULL" in dt]
        assert not nulls


def test_create_database_refreshes_columns_ext_view() -> None:
    with (
        fakesnow.patch(create_database_on_connect=False),
        snowflake.connector.connect() as conn,
        conn.cursor() as cur,
    ):
        cur.execute("""create database "my'db" """)
        cur.execute("""use database "my'db" """)
        cur.execute("use schema public")
        cur.execute("create table t_ext (t time(3), ts timestamp_tz(0))")
        assert [r[1] for r in cur.execute("describe table t_ext").fetchall()] == ["TIME(3)", "TIMESTAMP_TZ(0)"]
        assert [
            r[0]
            for r in cur.execute(
                "select datetime_precision from information_schema.columns "
                "where table_name = 'T_EXT' order by ordinal_position"
            ).fetchall()
        ] == [3, 0]
        cur.execute("select t, ts from t_ext")
        assert cur.description is not None
        assert [(d.type_code, d.scale) for d in cur.description] == [(12, 3), (7, 0)]


@pytest.mark.parametrize(
    ("table", "column"),
    [
        ("db1.information_schema.columns", "columns.table_name"),
        ("db1.information_schema.columns", "information_schema.columns.table_name"),
        ("db1.information_schema.columns", "db1.information_schema.columns.table_name"),
        ("information_schema.columns", "db1.information_schema.columns.table_name"),
    ],
)
def test_info_schema_qualified_column(cur: snowflake.connector.cursor.SnowflakeCursor, table: str, column: str):
    cur.execute("create table example (id int)")
    cur.execute(f"select {column} from {table} where {column} = 'EXAMPLE'")
    assert cur.fetchall() == [("EXAMPLE",)]


def test_info_schema_qualified_columns_in_join(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (id int)")
    cur.execute(
        """
        select information_schema.tables.table_type, information_schema.columns.column_name
        from information_schema.tables
        join information_schema.columns
            on information_schema.tables.table_name = information_schema.columns.table_name
        where information_schema.tables.table_name = 'EXAMPLE'
        """
    )
    assert cur.fetchall() == [("BASE TABLE", "ID")]


@pytest.mark.parametrize(
    "sql",
    [
        "select other_db.information_schema.columns.table_name "
        "from db1.information_schema.columns where table_name = 'EXAMPLE'",
        "select information_schema.columns.table_name "
        "from (select table_name from db1.information_schema.columns where table_name = 'EXAMPLE') as columns",
        "with columns as (select 'EXAMPLE' as table_name) select information_schema.columns.table_name from columns",
        "select information_schema.columns.table_name "
        "from db1.information_schema.columns c where c.table_name = 'EXAMPLE'",
    ],
)
def test_info_schema_qualified_column_out_of_scope_fails(
    cur: snowflake.connector.cursor.SnowflakeCursor,
    sql: str,
):
    cur.execute("create table example (id int)")
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc_info:
        cur.execute(sql)
    assert exc_info.value.errno == 904
