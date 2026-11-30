# ruff: noqa: E501

from datetime import datetime

import pytest
import pytz
import snowflake.connector.cursor
import snowflake.connector.errors
from dirty_equals import IsDatetime
from snowflake.connector.cursor import ResultMetadata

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
    cur.execute("CREATE SCHEMA db1.public")
    cur.execute("CREATE TABLE db1.public.pub_only (id INT)")
    cur.execute("USE SCHEMA db1.schema1")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute(sql)
    assert excinfo.value.errno == 2003
    assert excinfo.value.sqlstate == "42S02"


def test_qualified_public_table_ddl_records_metadata_in_public(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("CREATE SCHEMA db1.public")
    cur.execute("CREATE TABLE db1.public.pub_target (id INT)")
    cur.execute("USE SCHEMA db1.schema1")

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
            XBINARY BINARY, XARRAY ARRAY, XOBJECT OBJECT, XVARIANT VARIANT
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
        ("XARRAY", "ARRAY"),
        ("XOBJECT", "OBJECT"),
        ("XVARIANT", "VARIANT"),
    ]


def test_info_schema_columns_semi_structured_added(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create or replace table example (id int)")
    cur.execute("alter table example add column xarray array, xobject object")

    cur.execute(
        """
        select column_name,data_type
        from information_schema.columns where table_name = 'EXAMPLE' order by ordinal_position
        """
    )

    assert cur.fetchall() == [("ID", "NUMBER"), ("XARRAY", "ARRAY"), ("XOBJECT", "OBJECT")]


def test_info_schema_columns_semi_structured_replaced(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create or replace table example (x array)")
    cur.execute("create or replace table example (x variant)")

    cur.execute("select data_type from information_schema.columns where table_name = 'EXAMPLE'")

    assert cur.fetchall() == [("VARIANT",)]


# Each case checks that the column's declared type follows one DDL lifecycle operation.
@pytest.mark.parametrize(
    ("statements", "column", "data_type"),
    [
        (["create or replace table example as select parse_json('[]') x"], "X", "VARIANT"),
        (["drop table example", "create table example as select parse_json('[]') x"], "X", "VARIANT"),
        (["alter table example drop column x", "alter table example add column x variant"], "X", "VARIANT"),
        (["alter table example rename column x to y"], "Y", "ARRAY"),
        (["alter table example rename to renamed", "alter table renamed rename to example"], "X", "ARRAY"),
        (["create table if not exists example (x object)"], "X", "ARRAY"),
        (["alter table example add column if not exists x object"], "X", "ARRAY"),
    ],
    ids=[
        "replace-ctas",
        "drop-recreate",
        "drop-add-column",
        "rename-column",
        "rename-table",
        "create-noop",
        "add-noop",
    ],
)
def test_info_schema_columns_semi_structured_lifecycle(
    cur: snowflake.connector.cursor.SnowflakeCursor, statements: list[str], column: str, data_type: str
):
    cur.execute("create table example (id int, x array)")
    for statement in statements:
        cur.execute(statement)
    cur.execute(
        "select data_type from information_schema.columns where table_name = 'EXAMPLE' and column_name = %s",
        (column,),
    )
    assert cur.fetchall() == [(data_type,)]


def test_info_schema_columns_semi_structured_renamed_table(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (x array)")
    cur.execute("alter table example rename to renamed")
    cur.execute("select data_type from information_schema.columns where table_name = 'RENAMED'")
    assert cur.fetchall() == [("ARRAY",)]


def test_info_schema_columns_semi_structured_rename_reuses_name(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (x array, y variant)")
    cur.execute("alter table example drop column x")
    cur.execute("alter table example rename column y to x")
    cur.execute("select data_type from information_schema.columns where table_name = 'EXAMPLE'")
    assert cur.fetchall() == [("VARIANT",)]


def test_info_schema_columns_semi_structured_failed_replace(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (x array)")
    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        cur.execute("create or replace table example as select missing_column")
    cur.execute("select data_type from information_schema.columns where table_name = 'EXAMPLE'")
    assert cur.fetchall() == [("ARRAY",)]


@pytest.mark.parametrize("definition", ["as select null::array x", "(x array) as select null::array y"])
def test_info_schema_columns_semi_structured_ctas(cur: snowflake.connector.cursor.SnowflakeCursor, definition: str):
    cur.execute(f"create table example {definition}")
    cur.execute("select column_name, data_type from information_schema.columns where table_name = 'EXAMPLE'")
    assert cur.fetchall() == [("X", "ARRAY")]


def test_info_schema_columns_semi_structured_quoted(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("""create table "example" ("x's" array)""")
    cur.execute("select column_name, data_type from information_schema.columns where table_name = %s", ("example",))
    assert cur.fetchall() == [("x's", "ARRAY")]


@pytest.mark.parametrize("namespace", ["db1.schema2", "db2.schema1"])
def test_info_schema_columns_semi_structured_namespace(cur: snowflake.connector.cursor.SnowflakeCursor, namespace: str):
    cur.execute("create database if not exists db2")
    cur.execute(f"create schema if not exists {namespace}")
    cur.execute("create table db1.schema1.example (x array)")
    cur.execute(f"create table {namespace}.example (x object)")
    cur.execute(f"create or replace table {namespace}.example as select parse_json('[]') x")
    cur.execute(
        "select data_type from db1.information_schema.columns where table_schema = 'SCHEMA1' and table_name = 'EXAMPLE'"
    )
    assert cur.fetchall() == [("ARRAY",)]


def test_info_schema_columns_semi_structured_like(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table source (x array, y object)")
    cur.execute("create table example like source")
    cur.execute("select column_name, data_type from information_schema.columns where table_name = 'EXAMPLE'")
    assert cur.fetchall() == [("X", "ARRAY"), ("Y", "OBJECT")]


@pytest.mark.parametrize(
    ("statements", "data_type"),
    [
        (["create view example as select parse_json('[]')::array x"], "ARRAY"),
        (
            [
                "create view example as select parse_json('[]')::array x",
                "create view if not exists example as select 1 x",
            ],
            "ARRAY",
        ),
        (
            [
                "create view example as select parse_json('[]')::array x",
                "create or replace view example as select parse_json('[]') x",
            ],
            "VARIANT",
        ),
        (
            [
                "create view example as select parse_json('[]')::array x",
                "drop view example",
                "create view example as select parse_json('[]') x",
            ],
            "VARIANT",
        ),
    ],
    ids=["create", "create-noop", "replace", "drop-recreate"],
)
def test_info_schema_columns_semi_structured_view(
    cur: snowflake.connector.cursor.SnowflakeCursor, statements: list[str], data_type: str
):
    for statement in statements:
        cur.execute(statement)
    cur.execute("select data_type from information_schema.columns where table_name = 'EXAMPLE'")
    assert cur.fetchall() == [(data_type,)]


def test_info_schema_columns_renamed_view(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create view example as select parse_json('[]')::array x, 'a'::varchar(5) s")
    cur.execute("alter view example rename to renamed")
    cur.execute(
        "select column_name, data_type, character_maximum_length from information_schema.columns "
        "where table_name = 'RENAMED' order by ordinal_position"
    )
    assert cur.fetchall() == [("X", "ARRAY", None), ("S", "TEXT", 5)]


@pytest.mark.parametrize("kind", ["table", "view"])
def test_info_schema_columns_rename_of_missing_source(cur: snowflake.connector.cursor.SnowflakeCursor, kind: str):
    # renaming nothing leaves the existing destination's metadata as it is
    cur.execute("create table example (x array, s varchar(5))")
    cur.execute(f"alter {kind} if exists missing rename to example")
    cur.execute(
        "select column_name, data_type, character_maximum_length from information_schema.columns "
        "where table_name = 'EXAMPLE' order by ordinal_position"
    )
    assert cur.fetchall() == [("X", "ARRAY", None), ("S", "TEXT", 5)]


@pytest.mark.parametrize("if_exists", ["", "if exists "])
def test_info_schema_columns_view_renamed_by_alter_table(
    cur: snowflake.connector.cursor.SnowflakeCursor, if_exists: str
):
    # ALTER TABLE renames a view too
    cur.execute("create view example as select parse_json('[]')::array x, 'a'::varchar(5) s")
    cur.execute(f"alter table {if_exists}example rename to renamed")
    cur.execute(
        "select table_name, column_name, data_type, character_maximum_length from information_schema.columns "
        "where table_name in ('EXAMPLE', 'RENAMED') order by ordinal_position"
    )
    assert cur.fetchall() == [("RENAMED", "X", "ARRAY", None), ("RENAMED", "S", "TEXT", 5)]


@pytest.mark.parametrize("if_exists", ["", "if exists "])
def test_info_schema_columns_alter_view_rename_of_a_table(
    cur: snowflake.connector.cursor.SnowflakeCursor, if_exists: str
):
    cur.execute("create table example (x array)")
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute(f"alter view {if_exists}example rename to renamed")
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (900, "42601")
    assert excinfo.value.raw_msg == "SQL compilation error:\nEmpty SQL statement."

    # nothing was renamed, so the metadata stays with its table
    cur.execute(
        "select table_name, data_type from information_schema.columns where table_name in ('EXAMPLE', 'RENAMED')"
    )
    assert cur.fetchall() == [("EXAMPLE", "ARRAY")]


def test_info_schema_columns_failed_view_rename(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create view example as select parse_json('[]')::array x")
    cur.execute("create table taken (x int)")
    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        cur.execute("alter view example rename to taken")
    cur.execute("select data_type from information_schema.columns where table_name = 'EXAMPLE'")
    assert cur.fetchall() == [("ARRAY",)]


def test_info_schema_columns_set_data_type_drops_metadata(cur: snowflake.connector.cursor.SnowflakeCursor):
    # local-only: Snowflake rejects these type changes, see
    # https://docs.snowflake.com/en/sql-reference/sql/alter-table-column, but where fakesnow allows them
    # the column mustn't keep the old type's metadata.
    cur.execute("create table example (x array, s varchar(5))")
    cur.execute("alter table example alter column x set data type int")
    cur.execute("alter table example alter column s set data type int")
    cur.execute(
        "select column_name, data_type, character_maximum_length from information_schema.columns "
        "where table_name = 'EXAMPLE' order by ordinal_position"
    )
    assert cur.fetchall() == [("X", "NUMBER", None), ("S", "NUMBER", None)]
    cur.execute("select * from _fs_global._fs_information_schema._fs_columns_ext where ext_table_name = 'EXAMPLE'")
    assert cur.fetchall() == []


@pytest.mark.parametrize(
    "statement",
    [
        "create view example (a) as select parse_json('[]')::array x",
        "create view example (a comment 'only a comment') as select parse_json('[]')::array x",
        "create table example as select (parse_json('[]')::array) a",
        "create view example as select (parse_json('[]')::array) as a",
    ],
    ids=["view-column-list", "view-column-list-comment", "ctas-parenthesised", "view-parenthesised"],
)
def test_info_schema_columns_semi_structured_named_output(
    cur: snowflake.connector.cursor.SnowflakeCursor, statement: str
):
    cur.execute(statement)
    cur.execute("select column_name, data_type from information_schema.columns where table_name = 'EXAMPLE'")
    assert cur.fetchall() == [("A", "ARRAY")]


def test_info_schema_columns_timestamp_ltz(cur: snowflake.connector.cursor.SnowflakeCursor):
    # see https://docs.snowflake.com/en/sql-reference/data-types-datetime
    cur.execute("create table example (l timestamp_ltz, z timestamp_tz)")

    cur.execute(
        """
        select column_name,data_type
        from information_schema.columns where table_name = 'EXAMPLE' order by ordinal_position
        """
    )

    assert cur.fetchall() == [("L", "TIMESTAMP_LTZ"), ("Z", "TIMESTAMP_TZ")]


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
