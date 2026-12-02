# ruff: noqa: E501
# pyright: reportOptionalMemberAccess=false, reportOptionalSubscript=false

from __future__ import annotations

import datetime
import re
import tempfile
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest
import pytz
import snowflake.connector
import snowflake.connector.cursor
from snowflake.connector.errors import ProgrammingError

import fakesnow
from fakesnow.catalog_store import TableMetadataStore
from tests.utils import dindent, indent


def test_alias_on_join(conn: snowflake.connector.SnowflakeConnection):
    *_, cur = conn.execute_string(
        """
        CREATE OR REPLACE TEMPORARY TABLE TEST (COL VARCHAR);
        INSERT INTO TEST (COL) VALUES ('VARCHAR1'), ('VARCHAR2');
        CREATE OR REPLACE TEMPORARY TABLE JOINED (COL VARCHAR, ANOTHER VARCHAR);
        INSERT INTO JOINED (COL, ANOTHER) VALUES ('CHAR1', 'JOIN');
        SELECT
            T.COL
            , SUBSTR(T.COL, 4) AS ALIAS
            , J.ANOTHER
        FROM TEST AS T
        LEFT JOIN JOINED AS J
        ON ALIAS = J.COL;
        """
    )
    assert cur.fetchall() == [("VARCHAR1", "CHAR1", "JOIN"), ("VARCHAR2", "CHAR2", None)]


def test_alter_table(dcur: snowflake.connector.cursor.SnowflakeCursor):
    dcur.execute("create table table1 (id int)")
    dcur.execute("alter table table1 add column name varchar(20)")
    dcur.execute("alter table if exists table1 add column col1 int, col2 varchar(50)")
    dcur.execute("alter table if exists table1 add column if not exists col3 int, col4 varchar(50)")
    dcur.execute("select id, name, col1, col2, col3, col4 from table1")
    assert dcur.execute("alter table table1 cluster by (name)").fetchall() == [
        {"status": "Statement executed successfully."}
    ]
    assert dcur.execute("alter table table1 resume recluster").fetchall() == [
        {"status": "Statement executed successfully."}
    ]
    assert dcur.execute("alter table table1 suspend recluster").fetchall() == [
        {"status": "Statement executed successfully."}
    ]
    assert dcur.execute("alter table table1 drop clustering key").fetchall() == [
        {"status": "Statement executed successfully."}
    ]


def test_array_size(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("""select array_size(parse_json('["a","b"]'))""")
    assert cur.fetchall() == [(2,)]

    # when json is not an array
    cur.execute("""select array_size(parse_json('{"a":"b"}'))""")
    assert cur.fetchall() == [(None,)]

    cur.execute("""select array_size([])""")
    assert cur.fetchall() == [(0,)]


def test_array_agg(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create table table1 (id number, name varchar)")
    values = [(1, "foo"), (2, "bar"), (1, "baz"), (2, "qux")]

    dcur.executemany("insert into table1 values (%s, %s)", values)

    dcur.execute("select array_agg(name) as names from table1")
    assert dindent(dcur.fetchall()) == [{"NAMES": '[\n  "foo",\n  "bar",\n  "baz",\n  "qux"\n]'}]

    # using over

    dcur.execute(
        """
            SELECT DISTINCT
                ID
                , ANOTHER
                , ARRAY_AGG(DISTINCT COL) WITHIN GROUP (ORDER BY COL) OVER(PARTITION BY ID) AS COLS
            FROM (select column1 as ID, column2 as COL, column3 as ANOTHER from
            (VALUES (1, 's1', 'c1'),(1, 's2', 'c1'),(1, 's3', 'c1'),(2, 's1', 'c2'), (2,'s2','c2')))
            ORDER BY ID
            """
    )
    assert dindent(dcur.fetchall()) == [
        {"ID": 1, "ANOTHER": "c1", "COLS": '[\n  "s1",\n  "s2",\n  "s3"\n]'},
        {"ID": 2, "ANOTHER": "c2", "COLS": '[\n  "s1",\n  "s2"\n]'},
    ]


def test_array_agg_within_group(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("CREATE TABLE table1 (ID INT, amount INT)")

    # two unique ids, for id 1 there are 3 amounts, for id 2 there are 2 amounts
    values = [
        (2, 40),
        (1, 10),
        (1, 30),
        (2, 50),
        (1, 20),
    ]
    dcur.executemany("INSERT INTO TABLE1 VALUES (%s, %s)", values)

    dcur.execute("SELECT id, ARRAY_AGG(amount) WITHIN GROUP (ORDER BY amount DESC) amounts FROM table1 GROUP BY id")
    rows = dcur.fetchall()

    assert dindent(rows) == [
        {"ID": 1, "AMOUNTS": "[\n  30,\n  20,\n  10\n]"},
        {"ID": 2, "AMOUNTS": "[\n  50,\n  40\n]"},
    ]

    dcur.execute("SELECT id, ARRAY_AGG(amount) WITHIN GROUP (ORDER BY amount ASC) amounts FROM table1 GROUP BY id")
    rows = dcur.fetchall()

    assert dindent(rows) == [
        {"ID": 1, "AMOUNTS": "[\n  10,\n  20,\n  30\n]"},
        {"ID": 2, "AMOUNTS": "[\n  40,\n  50\n]"},
    ]


def test_object_agg(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create table test_table (id number, key_col varchar, value_col varchar)")
    values = [(1, "a", "x"), (1, "b", "y"), (2, "c", "z")]
    dcur.executemany("insert into test_table values (%s, %s, %s)", values)

    dcur.execute("select id, object_agg(key_col, to_variant(value_col)) as obj from test_table group by id order by id")
    assert dindent(dcur.fetchall()) == [
        {"ID": 1, "OBJ": '{\n  "a": "x",\n  "b": "y"\n}'},
        {"ID": 2, "OBJ": '{\n  "c": "z"\n}'},
    ]


def test_object_agg_skips_nulls(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create table test_table (id number, key_col varchar, value_col varchar)")
    values = [(1, "a", "x"), (1, "b", None), (1, "c", "z")]
    dcur.executemany("insert into test_table values (%s, %s, %s)", values)

    dcur.execute("select id, object_agg(key_col, to_variant(value_col)) as obj from test_table group by id order by id")
    assert dindent(dcur.fetchall()) == [
        {"ID": 1, "OBJ": '{\n  "a": "x",\n  "c": "z"\n}'},
    ]


def test_clone(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (ID int, FIRST_NAME varchar, ACTIVE boolean)")
    cur.execute("insert into customers values (1, 'Jenny', True)")

    cur.execute("create table customers2 clone db1.schema1.customers")
    cur.execute("select * from customers2")
    # TODO check tags are copied too
    assert cur.fetchall() == [(1, "Jenny", True)]


def test_create_database_respects_if_not_exists() -> None:
    with tempfile.TemporaryDirectory(prefix="fakesnow-test") as db_path, fakesnow.patch(db_path=db_path):
        cursor = snowflake.connector.connect().cursor()
        cursor.execute("CREATE DATABASE db2")

        with pytest.raises(ProgrammingError) as excinfo:
            cursor.execute("CREATE DATABASE db2")  # Fails as db already exists.

        assert (excinfo.value.errno, excinfo.value.sqlstate) == (2002, "42710")
        cursor.execute("CREATE DATABASE IF NOT EXISTS db2")


def test_create_table_as(dcur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    dcur.execute("create or replace table t1(id varchar) as select column1 from values (1)")
    dcur.execute("select * from t1")
    assert dcur.fetchall() == [{"ID": "1"}]

    dcur.execute("create or replace table t1(id varchar) as select * from values (1)")
    dcur.execute("select * from t1")
    assert dcur.fetchall() == [{"ID": "1"}]

    dcur.execute("create or replace table t1(id varchar) as (select column1 from values (1))")
    dcur.execute("select * from t1")
    assert dcur.fetchall() == [{"ID": "1"}]

    dcur.execute("create or replace table t1(id varchar) as (select * from values (1))")
    dcur.execute("select * from t1")
    assert dcur.fetchall() == [{"ID": "1"}]

    dcur.execute(
        "create or replace table t1(id int, payload variant) as select 1 as id, parse_json('{\"a\":1}') as payload"
    )
    dcur.execute("select id, payload from t1")
    assert dindent(dcur.fetchall()) == [{"ID": 1, "PAYLOAD": '{\n  "a": 1\n}'}]


def test_dateadd_date_cast(dcur: snowflake.connector.DictCursor):
    q = """
    SELECT
        dateadd(hour, 1, '2023-04-02'::date) as d_noop,
        dateadd(day, 1, '2023-04-02'::date) as d_day,
        dateadd(week, 1, '2023-04-02'::date) as d_week,
        dateadd(month, 1, '2023-04-02'::date) as d_month,
        dateadd(year, 1, '2023-04-02'::date) as d_year
    """

    dcur.execute(q)
    assert dcur.fetchall() == [
        {
            "D_NOOP": datetime.datetime(2023, 4, 2, 1, 0),
            "D_DAY": datetime.date(2023, 4, 3),
            "D_WEEK": datetime.date(2023, 4, 9),
            "D_MONTH": datetime.date(2023, 5, 2),
            "D_YEAR": datetime.date(2024, 4, 2),
        }
    ]


def test_dateadd_string_literal_timestamp_cast(dcur: snowflake.connector.cursor.DictCursor):
    q = """
    SELECT
        DATEADD('MINUTE', 3, '2023-04-02') AS D_MINUTE,
        DATEADD('HOUR', 3, '2023-04-02') AS D_HOUR,
        DATEADD('DAY', 3, '2023-04-02') AS D_DAY,
        DATEADD('WEEK', 3, '2023-04-02') AS D_WEEK,
        DATEADD('MONTH', 3, '2023-04-02') AS D_MONTH,
        DATEADD('YEAR', 3, '2023-04-02') AS D_YEAR
    ;
    """
    dcur.execute(q)

    assert dcur.fetchall() == [
        {
            "D_MINUTE": datetime.datetime(2023, 4, 2, 0, 3),
            "D_HOUR": datetime.datetime(2023, 4, 2, 3, 0),
            "D_DAY": datetime.datetime(2023, 4, 5, 0, 0),
            "D_WEEK": datetime.datetime(2023, 4, 23, 0, 0),
            "D_MONTH": datetime.datetime(2023, 7, 2, 0, 0),
            "D_YEAR": datetime.datetime(2026, 4, 2, 0, 0),
        }
    ]

    q = """
    SELECT
        DATEADD('MINUTE', 3, '2023-04-02 01:15:00') AS DT_MINUTE,
        DATEADD('HOUR', 3, '2023-04-02 01:15:00') AS DT_HOUR,
        DATEADD('DAY', 3, '2023-04-02 01:15:00') AS DT_DAY,
        DATEADD('WEEK', 3, '2023-04-02 01:15:00') AS DT_WEEK,
        DATEADD('MONTH', 3, '2023-04-02 01:15:00') AS DT_MONTH,
        DATEADD('YEAR', 3, '2023-04-02 01:15:00') AS DT_YEAR
    ;
    """
    dcur.execute(q)

    assert dcur.fetchall() == [
        {
            "DT_MINUTE": datetime.datetime(2023, 4, 2, 1, 18),
            "DT_HOUR": datetime.datetime(2023, 4, 2, 4, 15),
            "DT_DAY": datetime.datetime(2023, 4, 5, 1, 15),
            "DT_WEEK": datetime.datetime(2023, 4, 23, 1, 15),
            "DT_MONTH": datetime.datetime(2023, 7, 2, 1, 15),
            "DT_YEAR": datetime.datetime(2026, 4, 2, 1, 15),
        }
    ]


def test_datediff_string_literal_timestamp_cast(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("SELECT DATEDIFF(DAY, '2023-04-02', '2023-03-02') AS D")
    assert cur.fetchall() == [(-31,)]

    cur.execute("SELECT DATEDIFF(HOUR, '2023-04-02', '2023-03-02') AS D")
    assert cur.fetchall() == [(-744,)]

    cur.execute("SELECT DATEDIFF(week, '2023-04-02', '2023-03-02') AS D")
    assert cur.fetchall() == [(-4,)]

    # noop
    cur.execute("select '2023-04-02'::timestamp as c1, '2023-03-02'::timestamp as c2, DATEDIFF(minute, c1, c2) AS D")
    assert cur.fetchall() == [(datetime.datetime(2023, 4, 2, 0, 0), datetime.datetime(2023, 3, 2, 0, 0), -44640)]


def test_equal_null(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select equal_null(NULL, NULL), equal_null(1, 1), equal_null(1, 2), equal_null(1, NULL)")
    assert cur.fetchall() == [(True, True, False, False)]


def test_error_syntax(cur: snowflake.connector.cursor.SnowflakeCursor):
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        # duckdb.ParserException
        cur.execute("create table tb1")

    assert "001003 (42000)" in str(excinfo.value)
    assert cur.sqlstate == "42000"

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        # sqlglot.errors.ParseError
        cur.execute("show tables db1.schema1")

    assert "001003 (42000)" in str(excinfo.value)
    assert cur.sqlstate == "42000"


def test_error_create_macro(cur: snowflake.connector.cursor.SnowflakeCursor):
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("CREATE MACRO double_it(x) AS x * 2")

    assert "001003 (42000)" in str(excinfo.value)
    assert cur.sqlstate == "42000"

    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        cur.execute("SELECT double_it(1)")


def test_error_not_implemented(cur: snowflake.connector.cursor.SnowflakeCursor):
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("SELECT TO_DECIMAL('1.2345', '99.9')")
    assert "not implemented. Please raise an issue via https://github.com/tekumara/fakesnow/issues/new" in str(
        excinfo.value
    )


def test_floats_are_64bit(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create or replace table example (f float, f4 float4, f8 float8, d double, r real)")
    cur.execute("insert into example values (1.23, 1.23, 1.23, 1.23, 1.23)")
    cur.execute("select * from example")
    # 32 bit floats will return 1.2300000190734863 rather than 1.23
    assert cur.fetchall() == [(1.23, 1.23, 1.23, 1.23, 1.23)]


def test_haversine(cur: snowflake.connector.cursor.SnowflakeCursor):
    # San Francisco (37.7749, -122.4194) to Los Angeles (34.0522, -118.2437) ~ 559 km
    cur.execute("SELECT ROUND(HAVERSINE(37.7749, -122.4194, 34.0522, -118.2437), 0)")
    assert cur.fetchone()[0] == 559.0

    # same point -> 0 km
    cur.execute("SELECT HAVERSINE(0, 0, 0, 0)")
    assert cur.fetchone()[0] == 0.0


def test_hex_decode_binary(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("SELECT HEX_DECODE_BINARY('EDF1439075A83A447FB8B630DDC9C8DE')")
    # NB: Snowflake returns bytesarray instead of bytes
    assert cur.fetchall() == [(b"\xed\xf1C\x90u\xa8:D\x7f\xb8\xb60\xdd\xc9\xc8\xde",)]


def test_hex_string(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("SELECT x'48656C6C6F'")
    assert cur.fetchone()[0] == bytearray(b"Hello")

    # binary parameters are converted to X'...' literals
    cur.execute("SELECT %s", (b"Hello",))
    assert cur.fetchone()[0] == bytearray(b"Hello")


def test_identifier(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create or replace table example (x int)")
    cur.execute("insert into example values(1)")
    cur.execute("select * from identifier('example')")
    assert cur.fetchall() == [(1,)]


def test_identifier_with_dollar_character(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    # shouldn't error
    cur.execute("CREATE DATABASE ORG$INTERNAL")


def test_number_38_0_is_int(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create or replace table example (i1 number(38,0))")
    cur.execute("insert into example values (123)")
    cur.execute("select * from example")
    results = cur.fetchall()
    assert results == [(123,)]
    # should not be Decimal
    assert isinstance(results[0][0], int)


def test_non_existent_table_throws_snowflake_exception(cur: snowflake.connector.cursor.SnowflakeCursor):
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as _:
        cur.execute("select * from this_table_does_not_exist")


def test_percentile_cont(conn: snowflake.connector.SnowflakeConnection):
    *_, cur = conn.execute_string(
        """
        create or replace table aggr(k int, v decimal(10,2));
        insert into aggr (k, v) values
            (0,  0),
            (0, 10),
            (0, 20),
            (0, 30),
            (0, 40),
            (1, 10),
            (1, 20),
            (2, 10),
            (2, 20),
            (2, 25),
            (2, 30),
            (3, 60),
            (4, NULL);
        select k, percentile_cont(0.25) within group (order by v)
            from aggr
            group by k
            order by k;
        """
    )
    assert cur.fetchall() == [
        (0, Decimal("10.00000")),
        (1, Decimal("12.50000")),
        (2, Decimal("17.50000")),
        (3, Decimal("60.00000")),
        (4, None),
    ]


def test_quoted_identifiers_ignore_case(dcur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    # no op
    dcur.execute("alter session set quoted_identifiers_ignore_case = false")
    assert dcur.fetchall() == [{"status": "Statement executed successfully."}]

    # no op
    dcur.execute("alter session unset quoted_identifiers_ignore_case")

    with pytest.raises(ProgrammingError) as excinfo:
        dcur.execute("alter session set quoted_identifiers_ignore_case = true")

    assert "not implemented" in str(excinfo.value)

    # other alter session params not implemented
    with pytest.raises(ProgrammingError) as excinfo:
        dcur.execute("alter session set JSON_INDENT = 1")

    assert "not implemented" in str(excinfo.value)

    with pytest.raises(ProgrammingError) as excinfo:
        dcur.execute("alter session unset JSON_INDENT")

    assert "not implemented" in str(excinfo.value)


def test_regex(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select regexp_replace('abc123', '\\\\D', '')")
    assert cur.fetchone() == ("123",)


def test_regex_substr(cur: snowflake.connector.cursor.SnowflakeCursor):
    # see https://docs.snowflake.com/en/sql-reference/functions/regexp_substr
    string1 = "It was the best of times, it was the worst of times."

    cur.execute(f"select regexp_substr('{string1}', 'the\\\\W+\\\\w+')")
    assert cur.fetchone() == ("the best",)

    cur.execute(f"select regexp_substr('{string1}', 'the\\\\W+\\\\w+', 1, 2)")
    assert cur.fetchone() == ("the worst",)

    cur.execute(f"select regexp_substr('{string1}', 'the\\\\W+(\\\\w+)', 1, 2, 'e', 1)")
    assert cur.fetchone() == ("worst",)

    # test for 'e' parameter without explicit group_num
    # see https://github.com/tekumara/fakesnow/issues/289
    cur.execute(f"select regexp_substr('{string1}', 'the\\\\W+(\\\\w+)', 1, 1, 'e')")
    assert cur.fetchone() == ("best",)


def test_random(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select random(420)")
    assert cur.fetchall() == [(-4068260216279105536,)]
    cur.execute("select random(420)")
    assert cur.fetchall() == [(-4068260216279105536,)]
    cur.execute("select random(419)")
    assert cur.fetchall() == [(1460638274662493184,)]
    assert cur.execute("select random()").fetchall() != cur.execute("select random()").fetchall()


def test_rowcount(cur: snowflake.connector.cursor.SnowflakeCursor):
    assert cur.rowcount is None
    cur.execute("create or replace table example(id int)")
    cur.execute("insert into example select * from (VALUES (1), (2), (3), (4));")
    assert cur.rowcount == 4
    cur.execute("select * from example where id > 1")
    assert cur.rowcount == 3
    cur.execute("update example set id = 22 where id > 2")
    assert cur.rowcount == 2


def test_sample(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example(id int)")
    cur.execute("insert into example select * from (VALUES (1), (2), (3), (4));")
    cur.execute("select * from example SAMPLE (50) SEED (999)")
    # sampling small sizes isn't exact
    assert cur.fetchall() == [(1,), (2,), (3,)]


def test_schema_create_and_use(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create schema jaffles")
    cur.execute("create table jaffles.customers (ID int, FIRST_NAME varchar, LAST_NAME varchar)")
    cur.execute("use schema jaffles")
    # fully qualified works too
    cur.execute("use schema db1.jaffles")
    cur.execute("insert into customers values (1, 'Jenny', 'P')")


def test_schema_drop(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create schema jaffles")
    cur.execute("create table jaffles.customers (ID int, FIRST_NAME varchar, LAST_NAME varchar)")
    # dropping schema drops its contents
    cur.execute("drop schema jaffles")


def test_select_from_values(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor(snowflake.connector.cursor.DictCursor) as cur:
        cur.execute("select * from values ('Amsterdam', 1), ('London', 2)")

        assert cur.fetchall() == [
            {"COLUMN1": "Amsterdam", "COLUMN2": 1},
            {"COLUMN1": "London", "COLUMN2": 2},
        ]

        cur.execute(
            "SELECT column2, column1, parse_json(column3) as pj FROM VALUES ('Amsterdam', 1, '[]'), ('London', 2, '{}')"
        )

        assert cur.fetchall() == [
            {"COLUMN2": 1, "COLUMN1": "Amsterdam", "PJ": "[]"},
            {"COLUMN2": 2, "COLUMN1": "London", "PJ": "{}"},
        ]


def test_split(cur: snowflake.connector.cursor.SnowflakeCursor):
    assert indent(cur.execute("select split('a,b,c', ',')").fetchall()) == [('[\n  "a",\n  "b",\n  "c"\n]',)]


def test_sqlglot_regression(cur: snowflake.connector.cursor.SnowflakeCursor):
    assert cur.execute(
        """with SOURCE_TABLE AS (SELECT '2024-01-01' AS start_date)
            SELECT date(a.start_date) from SOURCE_TABLE AS a"""
    ).fetchone() == (datetime.date(2024, 1, 1),)


def test_string_constant(cur: snowflake.connector.cursor.SnowflakeCursor):
    assert cur.execute("""
        select $$hello
world$$""").fetchall() == [("hello\nworld",)]


def test_tags_noop(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE TABLE table1 (id int)")
    cur.execute("ALTER TABLE table1 SET TAG foo='bar'")
    cur.execute("ALTER TABLE table1 MODIFY COLUMN name1 SET TAG foo='bar'")
    cur.execute("CREATE TAG cost_center COMMENT = 'cost_center tag'")
    cur.execute("DROP TAG cost_center")


def test_to_date(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute(
        "SELECT to_date(to_timestamp(0)), to_date(cast(to_timestamp(0) as timestamp(9))), to_date('2024-01-26')"
    )
    assert cur.fetchall() == [(datetime.date(1970, 1, 1), datetime.date(1970, 1, 1), datetime.date(2024, 1, 26))]


def test_to_decimal(cur: snowflake.connector.cursor.SnowflakeCursor):
    # see https://docs.snowflake.com/en/sql-reference/functions/to_decimal#examples
    cur.execute("create or replace table number_conv(expr varchar);")
    cur.execute("insert into number_conv values ('12.3456'), ('98.76546');")
    cur.execute("select expr, to_decimal(expr),  to_number(expr, 10, 1), to_numeric(expr, 10, 8) from number_conv;")

    assert cur.fetchall() == [
        ("12.3456", 12, Decimal("12.3"), Decimal("12.34560000")),
        ("98.76546", 99, Decimal("98.8"), Decimal("98.76546000")),
    ]


def test_truncate(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("CREATE TABLE example (i INTEGER)")
    dcur.execute("INSERT INTO example VALUES (1)")

    dcur.execute("TRUNCATE TABLE example")
    assert dcur.fetchall() == [{"status": "Statement executed successfully."}]

    dcur.execute("SELECT i FROM example")
    assert dcur.fetchall() == []


def test_sha2(cur: snowflake.connector.cursor.SnowflakeCursor):
    # see https://docs.snowflake.com/en/sql-reference/functions/sha2#examples
    cur.execute(
        "select sha2('Snowflake') as a, sha2_hex('Snowflake') as b, sha2('Snowflake', 256) as c, sha2_hex('Snowflake', 256) as d;"
    )

    assert cur.fetchall() == [
        ("1dbd59f661d68b90724f21084396b865497173e4d2714f4d91cf05fa5fc5e18d",) * 4,
    ]


def test_try_to_decimal(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute(
        "SELECT column1 AS orig_string, TRY_TO_DECIMAL(column1) AS dec, TRY_TO_DECIMAL(column1, 10, 2) AS dec_with_scale, TRY_TO_DECIMAL(column1, 4, 2) AS dec_with_range_err FROM VALUES ('345.123');"
    )
    assert cur.fetchall() == [
        (
            "345.123",
            Decimal("345"),
            Decimal("345.12"),
            None,
        ),
    ]


def test_trim_cast_varchar(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select trim(1), trim('  name 1  ')")
    assert cur.fetchall() == [("1", "name 1")]

    cur.execute("""select trim(parse_json('{"k1": "   v11  "}'):k1), trim(parse_json('{"k1": 21}'):k1)""")
    assert cur.fetchall() == [("v11", "21")]


def test_unquoted_identifiers_are_upper_cased(dcur: snowflake.connector.cursor.SnowflakeCursor):
    dcur.execute("create table customers (id int, first_name varchar, last_name varchar)")
    dcur.execute("insert into customers values (1, 'Jenny', 'P')")
    dcur.execute("select first_name, first_name as fname from customers")

    assert dcur.fetchall() == [
        {"FIRST_NAME": "Jenny", "FNAME": "Jenny"},
    ]

    dcur.execute("select first_name, first_name as fname from customers")
    assert dcur.fetchall() == [
        {"FIRST_NAME": "Jenny", "FNAME": "Jenny"},
    ]


def test_unquoted_name_does_not_match_quoted_lower_case_table(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table "customers" (id int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select * from customers")

    assert "002003 (42S02): SQL compilation error:\nObject 'CUSTOMERS' does not exist or not authorized." in str(
        excinfo.value
    )


def test_connection_runs_statements_after_a_table_case_error(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table "customers" (id int)')

    with pytest.raises(ProgrammingError):
        cur.execute("select * from customers")

    cur.execute("select 1")
    assert cur.fetchall() == [(1,)]


def _abort_transaction(
    conn: snowflake.connector.SnowflakeConnection, cur: snowflake.connector.cursor.SnowflakeCursor
) -> None:
    # outside autocommit, a runtime error aborts the transaction, see #499
    conn.autocommit(False)
    cur.execute("begin")
    with pytest.raises(ProgrammingError):
        cur.execute("select cast('bad' as int)")


def test_ddl_after_a_runtime_error_checks_table_case(
    conn: snowflake.connector.SnowflakeConnection, cur: snowflake.connector.cursor.SnowflakeCursor
):
    cur.execute('create table "customers" (id int)')
    _abort_transaction(conn, cur)

    # DDL ends the aborted transaction, and only then can the names be checked
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("create table copied as select * from customers")

    assert "002003 (42S02): SQL compilation error:\nObject 'CUSTOMERS' does not exist or not authorized." in str(
        excinfo.value
    )
    cur.execute("select count(*) from information_schema.tables where table_name = 'COPIED'")
    assert cur.fetchall() == [(0,)]


def test_ddl_after_a_runtime_error_runs(
    conn: snowflake.connector.SnowflakeConnection, cur: snowflake.connector.cursor.SnowflakeCursor
):
    cur.execute('create table "customers" (id int)')
    cur.execute('insert into "customers" values (7)')
    _abort_transaction(conn, cur)

    cur.execute('create table copied as select * from "customers"')

    assert cur.execute("select * from copied").fetchall() == [(7,)]


# DuckDB has no savepoints, so a statement that fails at runtime aborts its whole transaction, see #499
_QUERY_FAILS_AFTER_ABORT = pytest.mark.xfail(
    reason="DuckDB aborts the transaction, so the query fails with DuckDB's TransactionException", strict=True
)


@_QUERY_FAILS_AFTER_ABORT
def test_query_after_a_runtime_error_runs(
    conn: snowflake.connector.SnowflakeConnection, cur: snowflake.connector.cursor.SnowflakeCursor
):
    cur.execute('create table "customers" (id int)')
    _abort_transaction(conn, cur)

    assert cur.execute('select * from "customers"').fetchall() == []


@_QUERY_FAILS_AFTER_ABORT
def test_query_after_a_runtime_error_checks_table_case(
    conn: snowflake.connector.SnowflakeConnection, cur: snowflake.connector.cursor.SnowflakeCursor
):
    cur.execute('create table "customers" (id int)')
    _abort_transaction(conn, cur)

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select * from customers")

    assert "002003 (42S02): SQL compilation error:\nObject 'CUSTOMERS' does not exist or not authorized." in str(
        excinfo.value
    )


def test_quoted_lower_case_name_does_not_match_unquoted_table(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int)")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute('select * from "customers"')

    assert "002003 (42S02): SQL compilation error:\nObject '\"customers\"' does not exist or not authorized." in str(
        excinfo.value
    )


def test_schema_qualified_table_name_is_reported_with_current_database(
    cur: snowflake.connector.cursor.SnowflakeCursor,
):
    cur.execute('create table "customers" (id int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select * from schema1.customers")

    assert (
        "002003 (42S02): SQL compilation error:\nObject 'DB1.SCHEMA1.CUSTOMERS' does not exist or not authorized."
        in str(excinfo.value)
    )


def test_quoted_name_matches_its_own_case(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table "customers" (id int)')
    cur.execute('insert into "customers" values (1)')

    cur.execute('select id from "customers"')
    assert cur.fetchall() == [(1,)]


def test_unquoted_schema_does_not_match_quoted_lower_case_schema(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create schema db1."jaffles"')
    cur.execute('create table db1."jaffles".customers (id int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select * from db1.jaffles.customers")

    assert "002003 (02000): SQL compilation error:\nSchema 'DB1.JAFFLES' does not exist or not authorized." in str(
        excinfo.value
    )


def test_unquoted_schema_in_current_database_does_not_match_quoted_lower_case_schema(
    cur: snowflake.connector.cursor.SnowflakeCursor,
):
    cur.execute('create schema db1."jaffles"')
    cur.execute('create table db1."jaffles".customers (id int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select * from jaffles.customers")

    assert "002003 (02000): SQL compilation error:\nSchema 'DB1.JAFFLES' does not exist or not authorized." in str(
        excinfo.value
    )


def test_unquoted_database_does_not_match_quoted_lower_case_database(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create database "db_lc"')
    cur.execute('create schema "db_lc".jaffles')
    cur.execute('create table "db_lc".jaffles.customers (id int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select * from db_lc.jaffles.customers")

    assert "002003 (02000): SQL compilation error:\nDatabase 'DB_LC' does not exist or not authorized." in str(
        excinfo.value
    )


def test_joined_table_name_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int)")
    cur.execute('create table "orders" (customer_id int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select * from customers c join orders o on o.customer_id = c.id")

    assert "Object 'ORDERS' does not exist or not authorized." in str(excinfo.value)


def test_insert_target_name_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table "customers" (id int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("insert into customers values (1)")

    assert "002003 (42S02): SQL compilation error:\nTable 'CUSTOMERS' does not exist or not authorized." in str(
        excinfo.value
    )


@pytest.mark.xfail(
    reason="Snowflake looks up an INSERT target along SEARCH_PATH and inserts into PUBLIC.CUSTOMERS, "
    "fakesnow looks it up in the current schema only and fails with 002003 Table 'CUSTOMERS'",
    raises=ProgrammingError,
    strict=True,
)
def test_insert_target_falls_back_to_public(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create schema db1.public")
    cur.execute("create table db1.public.customers (id int)")
    cur.execute('create table db1.schema1."customers" (id int)')
    cur.execute("use schema db1.schema1")

    cur.execute("insert into customers values (42)")

    assert cur.execute("select * from db1.public.customers").fetchall() == [(42,)]
    assert cur.execute('select * from db1.schema1."customers"').fetchall() == []


def test_view_definition_does_not_fall_back_to_public(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create schema db1.public")
    cur.execute("create table db1.public.customers (id int)")
    cur.execute('create table db1.schema1."customers" (id int)')
    cur.execute("use schema db1.schema1")

    # SEARCH_PATH isn't used inside a view
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("create view customer_view as select * from customers")

    assert (
        "002003 (42S02): SQL compilation error:\nObject 'DB1.SCHEMA1.CUSTOMERS' does not exist or not authorized."
        in str(excinfo.value)
    )


def test_search_path_public_is_not_quoted_lower_case_public(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create schema db1."public"')
    cur.execute('create table db1."public".customers (id int)')
    cur.execute("use schema db1.schema1")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select * from customers")

    assert "002003 (42S02): SQL compilation error:\nObject 'CUSTOMERS' does not exist or not authorized." in str(
        excinfo.value
    )


def test_insert_overwrite_from_a_miscased_table_leaves_its_target(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int)")
    cur.execute("insert into customers values (1)")
    cur.execute('create table "staged" (id int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("insert overwrite into customers select id from staged")

    assert "002003 (42S02): SQL compilation error:\nObject 'STAGED' does not exist or not authorized." in str(
        excinfo.value
    )
    assert cur.execute("select * from customers").fetchall() == [(1,)]


def test_merge_is_unaffected_by_a_table_named_merge_candidates(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table "merge_candidates" (x int)')
    cur.execute("create table customers (id int, name varchar)")
    cur.execute("insert into customers values (1, 'old')")
    cur.execute("create table updates (id int, name varchar)")
    cur.execute("insert into updates values (1, 'new')")

    cur.execute(
        "merge into customers using updates on customers.id = updates.id when matched then update set name = updates.name"
    )

    assert cur.execute("select * from customers").fetchall() == [(1, "new")]


@pytest.mark.parametrize("sql", ["truncate table customers", "truncate customers", "truncate table schema1.customers"])
def test_truncate_target_name_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str):
    cur.execute('create table "customers" (id int)')
    cur.execute('insert into "customers" values (1)')

    # Snowflake names TRUNCATE's target with its database and schema, however it's written
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert (
        "002003 (42S02): SQL compilation error:\nTable 'DB1.SCHEMA1.CUSTOMERS' does not exist or not authorized."
        in str(excinfo.value)
    )
    assert cur.execute('select * from "customers"').fetchall() == [(1,)]


@pytest.mark.parametrize("target", ["customers", "schema1.customers"])
def test_copy_into_target_name_is_case_sensitive(
    cur: snowflake.connector.cursor.SnowflakeCursor, tmp_path: Path, target: str
):
    source = tmp_path / "customers.csv"
    source.write_text("1\n")
    cur.execute('create table "customers" (id int)')
    cur.execute("create stage customer_stage")
    cur.execute(f"put 'file://{source}' @customer_stage")

    # COPY INTO has its own error, which names the target as written
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(f"copy into {target} from @customer_stage")

    assert f"001757 (42601): SQL compilation error:\nTable '{target.upper()}' does not exist" in str(excinfo.value)
    assert cur.execute('select * from "customers"').fetchall() == []


def test_use_schema_main(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("use schema main")

    assert cur.execute("select current_schema()").fetchall() == [("MAIN",)]


def test_view_definition_resolves_in_the_view_schema(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create schema db1.other")
    cur.execute("create table db1.other.customers (id int)")
    cur.execute("insert into db1.other.customers values (2)")
    cur.execute('create table db1.schema1."customers" (id int)')
    cur.execute("use schema db1.schema1")

    cur.execute("create view other.customer_view as select * from customers")

    assert cur.execute("select * from other.customer_view").fetchall() == [(2,)]


def test_view_definition_checks_case_in_the_view_schema(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create schema db1.other")
    cur.execute('create table db1.other."customers" (id int)')
    cur.execute("create table db1.schema1.customers (id int)")
    cur.execute("use schema db1.schema1")

    # Snowflake names a table a view's definition names with its database and schema
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("create view other.customer_view as select * from customers")

    assert (
        "002003 (42S02): SQL compilation error:\nObject 'DB1.OTHER.CUSTOMERS' does not exist or not authorized."
        in str(excinfo.value)
    )


@pytest.mark.parametrize(
    "sql,rows",
    [
        # a CTE's definition sees only the CTEs before it
        (
            'with c as (select id from customers), "customers" as (select id from c where id = 2) '
            'select id from "customers"',
            [(2,)],
        ),
        (
            'with a as (select id from customers), "customers" as (select 99 as id) select id from a order by id',
            [(1,), (2,)],
        ),
        # so a CTE named like a table reads the table
        ('with "customers" as (select id from customers) select id from "customers" order by id', [(1,), (2,)]),
    ],
)
def test_cte_definition_sees_only_earlier_ctes(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str, rows: list):
    cur.execute("create table customers (id int)")
    cur.execute("insert into customers values (1), (2)")

    assert cur.execute(sql).fetchall() == rows


def test_cte_named_like_a_quoted_table_reads_it(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table "customers" (id int)')
    cur.execute('insert into "customers" values (5)')

    assert cur.execute('with customers as (select id from "customers") select id from customers').fetchall() == [(5,)]


@pytest.mark.parametrize(
    "sql",
    [
        "merge into customers using (with local_cte as (select 1 as id) select id from local_cte) s "
        "on customers.id = s.id when not matched then insert (id) values (s.id)",
        "delete from customers using (with local_cte as (select 1 as id) select id from local_cte) s "
        "where customers.id = s.id",
    ],
)
def test_using_subquery_reads_its_own_cte(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str):
    cur.execute("create table customers (id int)")
    cur.execute('create table "local_cte" (x int)')

    cur.execute(sql)


def test_quoted_cte_name_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int)")

    # C isn't the CTE "c", so it names a table
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute('with "c" as (select id from customers) select id from c')

    assert "002003 (42S02): SQL compilation error:\nObject 'C' does not exist or not authorized." in str(excinfo.value)


def test_table_named_like_a_quoted_cte_is_not_supported(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table c (id int)")

    # fakesnow-specific: Snowflake reads the table C, but DuckDB would read the CTE "c", so fakesnow refuses
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute('with "c" as (select 1 as id) select id from c')

    assert "not implemented" in str(excinfo.value)


def test_delete_using_a_table_after_a_subquery_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int)")
    cur.execute("insert into customers values (1)")
    cur.execute('create table "updates" (id int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("delete from customers using (select 1 as x) x, updates where customers.id = updates.id")

    assert "002003 (42S02): SQL compilation error:\nObject 'UPDATES' does not exist or not authorized." in str(
        excinfo.value
    )
    assert cur.execute("select * from customers").fetchall() == [(1,)]


def test_nested_cte_named_in_other_case_is_not_supported(cur: snowflake.connector.cursor.SnowflakeCursor):
    # fakesnow-specific: Snowflake reads the outer C, but DuckDB would read the inner "c"
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute('with c as (select 1 as id) select * from (with "c" as (select 2 as id) select * from c)')

    assert "not implemented" in str(excinfo.value)


@pytest.mark.parametrize("table", ["c", '"c"'])
@pytest.mark.parametrize(
    "sql",
    [
        # Snowflake returns 1, 2, 3
        "with c(n) as (select 1 union all select n + 1 from c where n < 3) select n from c order by n",
        # Snowflake fails with 001100 (42601) 'C' is an invalid Recursive CTE
        "with c as (select n from c) select n from c",
        "select * from (with c as (select n from c where n > 0) select n from c)",
        # Snowflake returns [(1,)]: the self-reference produces no rows, but fakesnow refuses it all the same
        "with c(n) as (select 1 union all select n + 1 from c where false) select n from c",
    ],
)
def test_cte_reading_itself_beside_a_table_named_like_it_is_not_supported(
    cur: snowflake.connector.cursor.SnowflakeCursor, table: str, sql: str
):
    cur.execute(f"create table {table} (n int)")
    cur.execute(f"insert into {table} values (7)")

    # fakesnow-specific: a CTE's definition sees the CTE itself, so Snowflake takes C for a recursive CTE,
    # but DuckDB, without RECURSIVE, would read the table
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert "not implemented" in str(excinfo.value)


@pytest.mark.parametrize(
    "sql,rows",
    [
        # C isn't used, so DuckDB doesn't read the table
        ("with c(n) as (select 1 union all select n + 1 from c where n < 3) select 42", [(42,)]),
        (
            "with c(n) as (select 1 union all select n + 1 from c where n < 3), d as (select n from c) select 42",
            [(42,)],
        ),
        (
            'with c(n) as (select 1 union all select n + 1 from c where n < 3), d as (select n from "d") select n from d',
            [(77,)],
        ),
        # RECURSIVE: both see C itself
        (
            "with recursive c(n) as (select 1 union all select n + 1 from c where n < 3) select n from c order by n",
            [(1,), (2,), (3,)],
        ),
    ],
)
def test_cte_reading_itself_beside_a_table_named_like_it(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str, rows: list
):
    cur.execute("create table c (n int)")
    cur.execute("insert into c values (7)")
    cur.execute('create table "d" (n int)')
    cur.execute('insert into "d" values (77)')

    assert cur.execute(sql).fetchall() == rows


@pytest.mark.parametrize(
    "sql",
    [
        # Snowflake returns 1, 2, 3, 4, 5
        'with "c" as (select 10 as n) select * from '
        "(with c(n) as (select 1 union all select n + 1 from c where n < 5) select n from c order by n)",
        # Snowflake fails with 001100 (42601) 'C' is an invalid Recursive CTE
        'with "c" as (select 10 as n) select * from (with c as (select n from c) select n from c)',
    ],
)
def test_cte_reading_itself_beside_an_enclosing_cte_named_in_other_case_is_not_supported(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str
):
    # fakesnow-specific: Snowflake takes the inner C for a recursive CTE, but DuckDB would read the enclosing "c"
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert "not implemented" in str(excinfo.value)


@pytest.mark.parametrize(
    "sql,rows",
    [
        # an enclosing CTE named exactly like it is read, as Snowflake does
        ("with c as (select 10 as n) select * from (with c as (select n from c) select n from c)", [(10,)]),
        # D, which reads the table C, isn't evaluated
        ('with "c" as (select 1 as n), d as (select n from c) select 42', [(42,)]),
        (
            'with c as (select 1 as n) select * from (with "c" as (select 2 as n), d as (select * from c) select 42)',
            [(42,)],
        ),
    ],
)
def test_cte_reading_an_enclosing_or_unevaluated_cte(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str, rows: list
):
    cur.execute("create table c (n int)")
    cur.execute("insert into c values (7)")

    assert cur.execute(sql).fetchall() == rows


@pytest.mark.parametrize(
    "setup,sql",
    [
        (
            ['create table "c" (n int)', 'insert into "c" values (1)'],
            'with recursive c(n) as (select n from "c" union all select n + 1 from c where n < 3) select n from c order by n',
        ),
        (
            [],
            'with "c" as (select 1 as n) select * from '
            '(with recursive c(n) as (select n from "c" union all select n + 1 from c where n < 3) select n from c order by n)',
        ),
    ],
)
def test_recursive_cte_anchor_reading_a_relation_in_other_case(
    cur: snowflake.connector.cursor.SnowflakeCursor, setup: list, sql: str
):
    for statement in setup:
        cur.execute(statement)

    # the anchor doesn't see the CTE in DuckDB, so it reads "c", as Snowflake does
    assert cur.execute(sql).fetchall() == [(1,), (2,), (3,)]


@pytest.mark.parametrize(
    "setup,sql",
    [
        (
            ['create table "c" (n int)', 'insert into "c" values (7)'],
            "with recursive c(n) as (select n from c union all select 1) select n from c order by n",
        ),
        (
            ['create table "c" (n int)', 'insert into "c" values (7)'],
            "with recursive c(n) as (select 1 as n union all by name select n + 1 as n from c where n < 3) select n from c",
        ),
        (
            ['create table "c" (n int)', 'insert into "c" values (7)'],
            "with recursive c(n) as (select n from c union all select 2 union all select n + 1 from c where n < 4) "
            "select n from c",
        ),
        (
            [],
            'with "c" as (select 10 as n) select * from '
            "(with recursive c(n) as (select n from c union all select 1) select n from c order by n)",
        ),
    ],
)
def test_recursive_cte_reading_itself_outside_its_recursive_term_is_not_supported(
    cur: snowflake.connector.cursor.SnowflakeCursor, setup: list, sql: str
):
    for statement in setup:
        cur.execute(statement)

    # fakesnow-specific: Snowflake fails with 001100 (42601) 'C' is an invalid Recursive CTE, but DuckDB, where only
    # a UNION's recursive term (not BY NAME) sees the CTE, would read "c"
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert "not implemented" in str(excinfo.value)


def test_view_naming_a_missing_table_like_a_cte_in_other_case(cur: snowflake.connector.cursor.SnowflakeCursor):
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(
            'create view v_miss as with "miss_c" as (select 1 as n), d as (select n from miss_c) select 42 as x'
        )

    assert (
        "002003 (42S02): SQL compilation error:\nObject 'DB1.SCHEMA1.MISS_C' does not exist or not authorized."
        in str(excinfo.value)
    )


def test_missing_table_named_like_a_cte_fails_before_a_refusal(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table c (n int)")

    # "d" reading the table C would be refused, but the table D doesn't exist
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(
            'with "c" as (select 1 as n), "d" as (select n from c) select * from (select * from (select * from d))'
        )

    assert "002003 (42S02): SQL compilation error:\nObject 'D' does not exist or not authorized." in str(excinfo.value)


def test_unevaluated_cte_reading_a_missing_table_named_like_a_cte(cur: snowflake.connector.cursor.SnowflakeCursor):
    # Snowflake checks the table C exists, though D isn't used
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute('with "c" as (select 1 as n), d as (select n from c) select 42')

    assert "002003 (42S02): SQL compilation error:\nObject 'C' does not exist or not authorized." in str(excinfo.value)


@pytest.mark.parametrize(
    "sql",
    [
        "create view aux.out_v as with c(n) as (select 1 union all select n + 1 from c where n < 3) select n from c",
        "create temporary view aux.out_v as "
        "with c(n) as (select 1 union all select n + 1 from c where n < 3) select n from c",
        "create table aux.out_t as with c(n) as (select 1 union all select n + 1 from c where n < 3) select n from c",
    ],
)
def test_cte_reading_itself_created_in_another_schema_is_not_supported(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str
):
    cur.execute("create schema db1.aux")
    cur.execute("use schema db1.schema1")
    cur.execute("create table c (n int)")
    cur.execute("insert into c values (7)")

    # fakesnow-specific: Snowflake takes C for a recursive CTE, and the view or table has 1, 2, 3, but DuckDB
    # would read the table C in the current schema
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert "not implemented" in str(excinfo.value)


@pytest.mark.parametrize(
    "setup,sql,rows",
    [
        # DuckDB, as Snowflake, matches only ASCII letters regardless of case
        ([], 'with "é" as (select 1 as n), "É" as (select 2 as n) select * from "É"', [(2,)]),
        ([], 'with "ß" as (select 1 as n), "SS" as (select 2 as n) select * from "SS"', [(2,)]),
        (
            ['create table "É" (n int)', 'insert into "É" values (7)'],
            'with "é" as (select 1 as n) select * from "É"',
            [(7,)],
        ),
        (
            ['create table "SS" (n int)', 'insert into "SS" values (7)'],
            'with "ß" as (select 1 as n) select * from "SS"',
            [(7,)],
        ),
        ([], 'with "É" as (select 1 as n) select * from (with "é" as (select 2 as n) select * from "É")', [(1,)]),
    ],
)
def test_cte_names_differing_in_non_ascii_case_are_distinct(
    cur: snowflake.connector.cursor.SnowflakeCursor, setup: list, sql: str, rows: list
):
    for statement in setup:
        cur.execute(statement)

    assert cur.execute(sql).fetchall() == rows


@pytest.mark.parametrize("outer,name", [("é", "É"), ("ß", "SS")])
def test_cte_reading_itself_beside_a_cte_differing_in_non_ascii_case_is_not_supported(
    cur: snowflake.connector.cursor.SnowflakeCursor, outer: str, name: str
):
    cur.execute(f'create table "{name}" (n int)')
    cur.execute(f'insert into "{name}" values (7)')

    # fakesnow-specific: the enclosing CTE isn't named like it, so Snowflake takes the inner one for a recursive
    # CTE (and returns 1, 2, 3 for SS, or fails with 001100 for É), but DuckDB would read the table
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(
            f'with "{outer}" as (select 7 as n) select * from '
            f'(with "{name}"(n) as (select 1 union all select n + 1 from "{name}" where n < 3) select * from "{name}")'
        )

    assert "not implemented" in str(excinfo.value)


@pytest.mark.parametrize(
    "sql,rows",
    [
        ("with c as (select 11 as n) select * from (with c as (select * from c) select * from c)", [(11,)]),
        ("with c as (select 1 as id) select * from (with c as (select id from c) select id from c)", [(1,)]),
        ("with c as (select 1 as id), d as (with c as (select id from c) select id from c) select * from d", [(1,)]),
        (
            "with c as (select 10 as id) select * from t_same where exists "
            "(with c as (select id from c) select 1 from c where id = 10)",
            [(99,)],
        ),
    ],
)
def test_nested_cte_reading_an_enclosing_cte_of_its_name(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str, rows: list
):
    cur.execute("create table t_same (id int)")
    cur.execute("insert into t_same values (99)")
    cur.execute("create table c (id int)")

    # the nested C's definition reads the enclosing C, not the table C
    assert cur.execute(sql).fetchall() == rows


@pytest.mark.xfail(
    reason="Snowflake ignores a nested CTE named exactly like an enclosing one and returns 10, "
    "DuckDB reads the nested one and returns 20",
    strict=True,
)
def test_nested_cte_named_like_an_enclosing_cte_is_ignored(cur: snowflake.connector.cursor.SnowflakeCursor):
    sql = "with a as (select 10 as id) select * from (with a as (select 20 as id) select id from a)"

    assert cur.execute(sql).fetchall() == [(10,)]


def test_cte_reading_a_table_named_in_other_case_reads_it(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table "c" (n int)')
    cur.execute('insert into "c" values (7)')

    assert cur.execute('with c as (select n from "c") select n from c').fetchall() == [(7,)]


def test_view_with_column_list_resolves_in_the_view_schema(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create schema db1.other")
    cur.execute('create table db1.other."customers" (id int)')
    cur.execute("create table db1.schema1.customers (id int)")
    cur.execute("use schema db1.schema1")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("create view other.customer_view(x) as select * from customers")

    assert (
        "002003 (42S02): SQL compilation error:\nObject 'DB1.OTHER.CUSTOMERS' does not exist or not authorized."
        in str(excinfo.value)
    )


def test_use_without_object_type_uses_a_schema_when_qualified(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create schema db1.other")
    cur.execute("use db1.schema1")

    assert cur.execute("select current_schema()").fetchall() == [("SCHEMA1",)]


@pytest.mark.parametrize("sql", ['use db1."schema1"', 'use "db1"'])
def test_use_without_object_type_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str):
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert "002043 (02000): SQL compilation error:\nObject does not exist, or operation cannot be performed." in str(
        excinfo.value
    )


@pytest.mark.parametrize(
    "sql,message",
    [
        (
            'select * from "information_schema".tables',
            "002003 (02000): SQL compilation error:\nSchema 'DB1.\"information_schema\"' does not exist",
        ),
        (
            'select * from information_schema."tables"',
            "002003 (42S02): SQL compilation error:\nObject 'DB1.INFORMATION_SCHEMA.\"tables\"' does not exist",
        ),
    ],
)
def test_information_schema_names_are_case_sensitive(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str, message: str
):
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert message in str(excinfo.value)


def test_use_schema_name_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create schema db1."jaffles"')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("use schema db1.jaffles")

    assert "002043 (02000): SQL compilation error:\nObject does not exist, or operation cannot be performed." in str(
        excinfo.value
    )


def test_unquoted_column_does_not_match_quoted_lower_case_column(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table customers ("id" int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select id from customers")

    assert (excinfo.value.errno, excinfo.value.sqlstate) == (904, "42000")
    assert "invalid identifier 'ID'" in str(excinfo.value)


def test_ddl_after_a_runtime_error_checks_column_case(
    conn: snowflake.connector.SnowflakeConnection, cur: snowflake.connector.cursor.SnowflakeCursor
):
    cur.execute('create table "foo" ("bar" int)')
    _abort_transaction(conn, cur)

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute('create table copied as select bar from "foo"')

    assert (excinfo.value.errno, excinfo.value.sqlstate) == (904, "42000")
    assert "invalid identifier 'BAR'" in str(excinfo.value)


def test_quoted_lower_case_column_does_not_match_unquoted_column(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int)")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute('select "id" from customers')

    assert (excinfo.value.errno, excinfo.value.sqlstate) == (904, "42000")
    assert "invalid identifier '\"id\"'" in str(excinfo.value)


def test_qualified_column_name_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table customers ("id" int)')
    cur.execute("create table orders (customer_id int)")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select o.customer_id from orders o join customers c on c.id = o.customer_id")

    assert "invalid identifier 'C.ID'" in str(excinfo.value)


def test_column_name_case_follows_a_cte(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table customers ("id" int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute('with c as (select "id" from customers) select id from c')

    assert "invalid identifier 'ID'" in str(excinfo.value)


def test_insert_column_name_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int)")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute('insert into customers ("Id") values (1)')

    assert "invalid identifier '\"Id\"'" in str(excinfo.value)


def test_update_column_name_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table customers ("id" int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("update customers set id = 1")

    assert "invalid identifier 'ID'" in str(excinfo.value)


def test_correlated_column_binds_to_outer_query(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int)")
    cur.execute("insert into customers values (1)")
    cur.execute('create table orders ("id" int)')
    cur.execute("insert into orders values (2)")

    cur.execute(
        'select customers.id from customers where exists (select 1 from orders where "id" = 2 and customers.id = 1)'
    )
    assert cur.fetchall() == [(1,)]


def test_correlated_column_named_in_other_case_by_the_subquery_is_not_supported(
    cur: snowflake.connector.cursor.SnowflakeCursor,
):
    cur.execute("create table customers (id int)")
    cur.execute('create table orders ("id" int)')

    # fakesnow-specific: Snowflake binds id to customers' ID, but DuckDB would bind orders' "id"
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select customers.id from customers where exists (select 1 from orders where id = 1)")

    assert "not implemented" in str(excinfo.value)


def test_correlated_column_with_a_reused_alias_is_not_supported(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int)")
    cur.execute('create table orders ("id" int)')

    # fakesnow-specific: the subquery's c is orders, which has id only in another case
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select c.id from customers c where exists (select 1 from orders c where id = 1)")

    assert "not implemented" in str(excinfo.value)


def test_column_named_in_other_case_by_another_source_is_not_supported(
    cur: snowflake.connector.cursor.SnowflakeCursor,
):
    cur.execute('create table customers ("id" int)')
    cur.execute("create table orders (id int)")

    # fakesnow-specific: Snowflake binds id to orders' ID, but DuckDB finds it in both
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute('select id from customers join orders on customers."id" = orders.id')

    assert "not implemented" in str(excinfo.value)


def test_alias_named_like_a_column_in_other_case_is_not_supported(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table customers ("id" int, val int)')

    # fakesnow-specific: Snowflake binds id to the alias ID, but DuckDB would bind the column "id"
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select val as id, id + 10 from customers")

    assert "not implemented" in str(excinfo.value)


def test_group_by_alias_named_like_a_column_in_other_case_is_not_supported(
    cur: snowflake.connector.cursor.SnowflakeCursor,
):
    cur.execute('create table customers ("id" int, val int)')

    # fakesnow-specific: DuckDB groups by the column "id" rather than the alias ID
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select val as id from customers group by id")

    assert "not implemented" in str(excinfo.value)


def test_order_by_alias_named_like_a_column_in_other_case(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table customers ("id" int, val int)')
    cur.execute("insert into customers values (1, 20), (2, 10)")

    cur.execute("select val as id from customers order by id")
    assert cur.fetchall() == [(10,), (20,)]


def test_view_definition_column_names_resolve_in_the_view_schema(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create schema db1.other")
    cur.execute('create table db1.other.customers ("id" int)')
    cur.execute("create table db1.schema1.customers (id int)")
    cur.execute("use schema db1.schema1")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("create view other.customer_view as select id from customers")

    assert "invalid identifier 'ID'" in str(excinfo.value)


def test_unused_cte_does_not_stand_in_for_a_column(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table customers ("id" int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("with unused as (select 1 as id) select id from customers")

    assert "invalid identifier 'ID'" in str(excinfo.value)


@pytest.mark.parametrize(
    "sql",
    [
        'select "id" from customers group by 1 having id > 0',
        'select "id" from customers qualify id > 0',
    ],
)
def test_having_and_qualify_column_names_are_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str):
    cur.execute('create table customers ("id" int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert "invalid identifier 'ID'" in str(excinfo.value)


def test_set_operation_order_by_column_name_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table customers ("id" int)')
    cur.execute('create table orders ("id" int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute('select "id" from customers union select "id" from orders order by id')

    assert "invalid identifier 'ID'" in str(excinfo.value)


def test_table_alias_column_list_names_the_columns(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table customers ("id" int)')
    cur.execute("insert into customers values (3)")

    cur.execute("select c.id from customers as c(id)")
    assert cur.fetchall() == [(3,)]


def test_delete_using_column_name_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int)")
    cur.execute("insert into customers values (1)")
    cur.execute('create table updates ("id" int)')
    cur.execute("insert into updates values (1)")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("delete from customers using updates where customers.id = updates.id")

    assert "invalid identifier 'UPDATES.ID'" in str(excinfo.value)
    assert cur.execute("select * from customers").fetchall() == [(1,)]


@pytest.mark.parametrize(
    "sql",
    [
        "update customers as \"c\" set name = 'x' where c.id = 1",
        'delete from customers as "c" where c.id = 1',
    ],
)
def test_dml_column_qualifier_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str):
    cur.execute("create table customers (id int, name varchar)")
    cur.execute("insert into customers values (1, 'a')")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert "invalid identifier 'C.ID'" in str(excinfo.value)
    assert cur.execute("select * from customers").fetchall() == [(1, "a")]


def test_merge_column_qualifier_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table "customers" (id int, name varchar)')
    cur.execute("insert into \"customers\" values (1, 'a')")
    cur.execute("create table updates (id int, name varchar)")
    cur.execute("insert into updates values (1, 'b')")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(
            'merge into "customers" using updates on customers.id = updates.id '
            "when matched then update set name = updates.name"
        )

    assert "invalid identifier 'CUSTOMERS.ID'" in str(excinfo.value)
    assert cur.execute('select * from "customers"').fetchall() == [(1, "a")]


def test_merge_insert_values_name_the_source_columns(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int, name varchar)")
    cur.execute('create table updates ("id" int, name varchar)')
    cur.execute("insert into updates values (1, 'a')")

    # a bare column in INSERT VALUES is the source's, so the target's ID doesn't match it
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(
            'merge into customers using updates on customers.id = updates."id" '
            "when not matched then insert (id, name) values (id, name)"
        )

    assert "invalid identifier 'ID'" in str(excinfo.value)
    assert cur.execute("select * from customers").fetchall() == []


def test_update_from_join_using_column_name_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (name varchar)")
    cur.execute("insert into customers values ('a')")
    cur.execute("create table orders (id int)")
    cur.execute('create table updates ("id" int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("update customers set name = 'x' from orders join updates using (id)")

    assert "002004 (42601): SQL compilation error:\nInvalid identifier ID" in str(excinfo.value)
    assert cur.execute("select * from customers").fetchall() == [("a",)]


def test_column_is_not_matched_by_its_own_alias(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table customers ("id" int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select id as id from customers")

    assert "invalid identifier 'ID'" in str(excinfo.value)


def test_column_is_not_matched_by_a_later_alias(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table customers ("id" int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select id, 1 as id from customers")

    assert "invalid identifier 'ID'" in str(excinfo.value)


def test_quoted_column_is_not_matched_by_its_own_alias(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int)")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute('select "id" as "id" from customers')

    assert "invalid identifier '\"id\"'" in str(excinfo.value)


def test_update_set_column_is_checked_against_its_target(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table customers ("id" int)')
    cur.execute("create table updates (id int)")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("update customers set id = updates.id from updates")

    assert "invalid identifier 'ID'" in str(excinfo.value)


def test_update_set_column_is_checked_with_a_subquery_source(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table customers ("id" int)')
    cur.execute("create table updates (id int)")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("update customers set id = u.id from (select id from updates) u")

    assert "invalid identifier 'ID'" in str(excinfo.value)


def test_join_using_column_name_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int)")
    cur.execute('create table orders ("id" int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select * from customers join orders using (id)")

    assert "002004 (42601): SQL compilation error:\nInvalid identifier ID" in str(excinfo.value)


def test_merge_update_set_column_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int, name varchar)")
    cur.execute("insert into customers values (1, 'old')")
    cur.execute("create table updates (id int, name varchar)")
    cur.execute("insert into updates values (1, 'new')")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(
            "merge into customers using updates on customers.id = updates.id "
            'when matched then update set customers."name" = updates.name'
        )

    assert "invalid identifier 'CUSTOMERS.\"name\"'" in str(excinfo.value)
    assert cur.execute("select * from customers").fetchall() == [(1, "old")]


def test_merge_insert_column_error_leaves_matched_rows(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int, name varchar)")
    cur.execute("insert into customers values (1, 'old')")
    cur.execute("create table updates (id int, name varchar)")
    cur.execute("insert into updates values (1, 'gone'), (2, 'new')")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(
            "merge into customers using updates on customers.id = updates.id when matched then delete "
            'when not matched then insert ("id", name) values (updates.id, updates.name)'
        )

    assert "invalid identifier '\"id\"'" in str(excinfo.value)
    assert cur.execute("select * from customers").fetchall() == [(1, "old")]


def test_column_qualifier_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int)")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute('select c.id from customers as "c"')

    assert "invalid identifier 'C.ID'" in str(excinfo.value)


def test_update_from_cte_column_name_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int, v int)")
    cur.execute("insert into customers values (1, 0)")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute('update customers set v = c.id from (with s as (select 1 as "id") select * from s) c')

    assert "invalid identifier 'C.ID'" in str(excinfo.value)
    assert cur.execute("select * from customers").fetchall() == [(1, 0)]


def test_copy_into_column_list_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor, tmp_path: Path):
    source = tmp_path / "customers.csv"
    source.write_text("1\n")
    cur.execute('create table customers ("id" int)')
    cur.execute("create stage customer_stage")
    cur.execute(f"put 'file://{source}' @customer_stage")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("copy into customers (id) from @customer_stage")

    assert "invalid identifier 'ID'" in str(excinfo.value)
    assert cur.execute("select * from customers").fetchall() == []


def test_values_column_list_names_the_columns(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int, v int)")
    cur.execute("insert into customers values (1, 0)")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute('update customers set v = s.id from (values (99)) as s("id")')

    assert "invalid identifier 'S.ID'" in str(excinfo.value)
    assert cur.execute("select * from customers").fetchall() == [(1, 0)]


@pytest.mark.parametrize(
    "sql",
    [
        'select "id" from (select 1 as id, 2 as "id") s',
        'with s as (select 1 as id, 2 as "id") select "id" from s',
        'select "id" from (select 1, 2) s(id, "id")',
    ],
)
def test_source_with_columns_differing_only_in_case_is_not_supported(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str
):
    # fakesnow-specific: DuckDB matches either column, so fakesnow refuses
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert "not implemented" in str(excinfo.value)


@pytest.mark.parametrize("order_by", ["-id", "id + 0"])
def test_order_by_expression_over_an_alias_named_like_a_column_is_not_supported(
    cur: snowflake.connector.cursor.SnowflakeCursor, order_by: str
):
    cur.execute('create table customers ("id" int, val int)')

    # fakesnow-specific: in an expression, DuckDB binds the column "id" rather than the alias ID
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(f"select val as id from customers order by {order_by}")

    assert "not implemented" in str(excinfo.value)


def test_having_column_with_an_alias_named_in_other_case_is_not_supported(
    cur: snowflake.connector.cursor.SnowflakeCursor,
):
    cur.execute("create table customers (id int, g int, val int)")

    # fakesnow-specific: DuckDB could fall back to the alias "id". Snowflake binds the column ID, which isn't
    # grouped by, so fails with 000979 (42601) [CUSTOMERS.ID] is not a valid group by expression
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute('select g, max(val) as "id" from customers group by g having id > 150')

    assert "not implemented" in str(excinfo.value)


@pytest.mark.parametrize(
    "sql",
    [
        'select val as "id", (select id from orders) from customers',
        "select val as id, (select id from orders) from customers",
        "select val as id, (select id from items) from customers",
    ],
)
def test_subquery_column_does_not_bind_an_outer_alias(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str):
    cur.execute("create table customers (val int)")
    cur.execute('create table orders ("id" int)')
    cur.execute("create table items (x int)")

    # a subquery doesn't see the select aliases of the query it's in
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert (excinfo.value.errno, excinfo.value.sqlstate) == (904, "42000")
    assert "invalid identifier 'ID'" in str(excinfo.value)


@pytest.mark.xfail(
    reason='a LATERAL subquery isn\'t modelled, so the column is left to DuckDB, which reads "id", where Snowflake '
    "fails with 000904",
    strict=True,
)
def test_column_name_is_case_sensitive_beside_a_lateral(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table customers ("id" int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select id from customers, lateral (select 1 as y) l")

    assert "invalid identifier 'ID'" in str(excinfo.value)


def test_recursive_cte_column_list_names_the_columns(cur: snowflake.connector.cursor.SnowflakeCursor):
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(
            'with recursive c("id") as (select 1 union all select id + 1 from c where id < 3) select "id" from c'
        )

    assert "invalid identifier 'ID'" in str(excinfo.value)


@pytest.mark.parametrize(
    "sql",
    [
        "select * from customers natural join orders",
        'select "id" from customers union all by name select id from orders',
    ],
)
def test_matching_columns_by_name_across_cases_is_not_supported(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str
):
    cur.execute('create table customers ("id" int, x int)')
    cur.execute("create table orders (id int, y int)")

    # fakesnow-specific: DuckDB matches "id" and ID by name, which Snowflake doesn't
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert "not implemented" in str(excinfo.value)


@pytest.mark.parametrize(
    "sql",
    [
        "select * exclude (id) from customers",
        "select * replace (99 as id) from customers",
        "select * rename (id as x) from customers",
        "select c.* exclude (id) from customers c",
    ],
)
def test_star_modifier_column_name_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str):
    cur.execute('create table customers ("id" int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert "001431 (42601): SQL compilation error:\ncolumn 'ID' does not exist" in str(excinfo.value)


@pytest.mark.parametrize(
    "sql,qualifier",
    [
        ('select C.* from customers as "c"', "C"),
        ('select schema1."customers".* from customers', 'SCHEMA1."customers"'),
        ('select db1.schema1."customers".* from customers', 'DB1.SCHEMA1."customers"'),
    ],
)
def test_star_qualifier_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str, qualifier: str):
    cur.execute("create table customers (id int)")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert f"002001 (02000): SQL compilation error:\nObject '{qualifier}' does not exist or not authorized." in str(
        excinfo.value
    )


def test_parenthesised_join_using_column_name_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (a int)")
    cur.execute("create table orders (a int, id int)")
    cur.execute('create table items ("id" int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select * from customers join (orders join items using (id)) on customers.a = orders.a")

    assert "002004 (42601): SQL compilation error:\nInvalid identifier ID" in str(excinfo.value)


@pytest.mark.parametrize(
    "sql",
    [
        'with c("id") as (select * from customers) select id from c',
        'select id from (select * from customers) as s("id")',
        "select id from (select * from customers) s",
    ],
)
def test_star_and_column_list_name_the_columns(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str):
    cur.execute('create table customers ("id" int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert "invalid identifier 'ID'" in str(excinfo.value)


def test_delete_through_a_star_subquery_checks_column_case(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table customers ("v" int)')
    cur.execute("insert into customers values (10)")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("delete from customers where exists (select 1 from (select * from customers) s where V = 10)")

    assert "invalid identifier 'V'" in str(excinfo.value)
    assert cur.execute("select * from customers").fetchall() == [(10,)]


def test_write_through_flatten_checks_column_case(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table customers ("v" int)')
    cur.execute("insert into customers values (10)")

    # FLATTEN's columns are SEQ, KEY, PATH, INDEX, VALUE and THIS, so V can only be customers' "v"
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(
            "delete from customers where exists "
            "(select 1 from table(flatten(input => parse_json('[1]'))) f where V = 10)"
        )

    assert (excinfo.value.errno, excinfo.value.sqlstate) == (904, "42000")
    assert "invalid identifier 'V'" in str(excinfo.value)
    assert cur.execute("select * from customers").fetchall() == [(10,)]


@pytest.mark.parametrize(
    "sql",
    [
        "select x from customers, table(flatten(input => parse_json('[1]'))) f",
        "select x from customers, lateral flatten(input => parse_json('[1]')) f",
        "create table t2 as select x from customers, table(flatten(input => parse_json('[1]'))) f",
    ],
)
def test_column_beside_flatten_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str):
    cur.execute('create table customers ("x" int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert (excinfo.value.errno, excinfo.value.sqlstate) == (904, "42000")
    assert "invalid identifier 'X'" in str(excinfo.value)


@pytest.mark.xfail(
    reason="a table function other than FLATTEN isn't modelled, so V is left to DuckDB, which binds customers' "
    '"v" and deletes the row, where Snowflake fails with 000904',
    strict=True,
)
def test_write_through_a_table_function(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table customers ("v" int)')
    cur.execute("insert into customers values (10)")

    # GENERATOR has no columns, so Snowflake fails with 000904 (42000) invalid identifier 'V'
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("delete from customers where exists (select 1 from table(generator(rowcount => 1)) g where V = 10)")

    assert excinfo.value.errno == 904
    assert cur.execute("select * from customers").fetchall() == [(10,)]


@pytest.mark.parametrize(
    "sql,rows",
    [
        (
            "select id as id, (select count(*) from orders where orders.customer_id = id) as cnt "
            "from customers order by 1",
            [(1, 2), (2, 0)],
        ),
        (
            "select id as id from customers where exists (select 1 from orders where orders.customer_id = id) "
            "order by 1",
            [(1,)],
        ),
    ],
)
def test_correlated_column_beside_an_outer_alias_of_the_same_name(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str, rows: list
):
    cur.execute("create table customers (id int)")
    cur.execute("insert into customers values (1), (2)")
    cur.execute("create table orders (customer_id int)")
    cur.execute("insert into orders values (1), (1)")

    assert cur.execute(sql).fetchall() == rows


@pytest.mark.parametrize(
    "sql,rows",
    [
        ('select id * 10 as "id" from customers where id = 2', [(20,)]),
        ('select id * 10 as "id" from customers group by id order by 1', [(10,), (20,)]),
    ],
)
def test_where_and_group_by_column_beside_an_alias_in_other_case(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str, rows: list
):
    cur.execute("create table customers (id int)")
    cur.execute("insert into customers values (1), (2)")

    assert cur.execute(sql).fetchall() == rows


@pytest.mark.parametrize(
    "sql,rows",
    [
        # DuckDB binds the table column, as Snowflake does, for a grouped HAVING column, one inside an
        # aggregate, a QUALIFY column and an ORDER BY expression
        ('select id * 10 as "id" from customers group by id having id > 1 order by 1', [(20,)]),
        ('select id * 10 as "id" from customers group by id having max(id) > 1 order by 1', [(20,)]),
        ('select id * 10 as "id" from customers qualify row_number() over (order by id) > 0 and id > 1', [(20,)]),
        ('select id * 10 as "id" from customers order by id + 0', [(10,), (20,)]),
    ],
)
def test_having_qualify_and_order_by_column_beside_an_alias_in_other_case(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str, rows: list
):
    cur.execute("create table customers (id int)")
    cur.execute("insert into customers values (1), (2)")

    assert cur.execute(sql).fetchall() == rows


@pytest.mark.parametrize(
    "order_by", ["(id)", "((id)) desc", "id collate 'en'", "collate(id, 'en')", "(id collate 'en')"]
)
def test_wrapped_bare_order_by_column_beside_an_alias_in_other_case_is_not_supported(
    cur: snowflake.connector.cursor.SnowflakeCursor, order_by: str
):
    cur.execute("create table customers (id varchar)")
    cur.execute("insert into customers values ('a'), ('b'), ('c')")

    # fakesnow-specific: Snowflake orders by the column ID, but DuckDB orders by the alias "id", which
    # reverses the order, as it does for a bare column
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(
            f"""select case id when 'a' then 'z' when 'b' then 'y' else 'x' end as "id" from customers
            order by {order_by}"""
        )

    assert "not implemented" in str(excinfo.value)


@pytest.mark.parametrize("group_by", ["1", "(id)", "rollup(id)", "cube(id)", "grouping sets ((id), ())"])
def test_having_column_grouped_in_other_forms_beside_an_alias_in_other_case(
    cur: snowflake.connector.cursor.SnowflakeCursor, group_by: str
):
    cur.execute("create table customers (id int)")
    cur.execute("insert into customers values (1), (2), (3)")

    cur.execute(f'select id, -id as "id" from customers group by {group_by} having id > 1 order by 1')
    assert cur.fetchall() == [(2, -2), (3, -3)]


@pytest.mark.parametrize("constant", ["1", "2"])
def test_group_by_ordinal_of_a_constant(cur: snowflake.connector.cursor.SnowflakeCursor, constant: str):
    cur.execute("create table customers (id int)")
    cur.execute("insert into customers values (1), (2), (3)")

    # the constant an ordinal names isn't itself an ordinal
    cur.execute(f"select {constant}, id from customers group by 1, 2 having id > 1 order by 2")
    assert cur.fetchall() == [(int(constant), 2), (int(constant), 3)]


def test_having_column_grouped_by_ordinal_of_a_star(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int)")
    cur.execute("insert into customers values (1), (2), (3)")

    cur.execute('select *, -id as "id" from customers group by 1 having id > 1 order by 1')
    assert cur.fetchall() == [(2, -2), (3, -3)]


def test_having_column_grouped_by_ordinal_of_a_renaming_star(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int, v int)")
    cur.execute("insert into customers values (1, 10), (2, 20), (3, 30)")

    cur.execute('select * rename (v as w), -id as "id" from customers group by 1, 2 having id > 1 order by 1')
    assert cur.fetchall() == [(2, 20, -2), (3, 30, -3)]


@pytest.mark.xfail(
    reason="which column an ordinal past a star with ILIKE or LIKE groups by isn't worked out, so it's left to "
    "DuckDB, which runs it, where Snowflake fails",
    strict=True,
)
@pytest.mark.parametrize("star,errno", [("* ilike 'v%'", 979), ("* like 'v%'", 1003)])
def test_group_by_ordinal_of_a_filtered_star(cur: snowflake.connector.cursor.SnowflakeCursor, star: str, errno: int):
    cur.execute("create table customers (id int, v int)")

    # Snowflake fails: * ILIKE with 000979 (42601) [CUSTOMERS.ID] is not a valid group by expression, as V, not
    # ID, is grouped by, and * LIKE, which isn't Snowflake syntax, with 001003 (42000) syntax error
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(f'select {star}, -max(id) as "id" from customers group by 1 having id > 1')

    assert excinfo.value.errno == errno


@pytest.mark.parametrize(
    "sql",
    [
        'select q."ID" from (select (select * from s) as "id", 7 as "ID") q',
        'select q."ID" from (select (select s.* from s) as "id", 7 as "ID") q',
        'with q as (select (select * from s) as "id", 7 as "ID") select q."ID" from q',
    ],
)
def test_scalar_subquery_star_is_one_column_of_its_query(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str):
    cur.execute("create table s (value int)")
    cur.execute("insert into s values (42)")

    # fakesnow-specific: the subquery's * is a single column, "id", so the query still has columns "id" and
    # "ID". Snowflake selects 7; DuckDB can't tell them apart, so fakesnow refuses rather than return 42
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert "not implemented" in str(excinfo.value)


@pytest.mark.xfail(
    reason="Snowflake doesn't take GROUP BY id COLLATE '' as grouping id and fails with 001104 (42601), "
    "fakesnow, as DuckDB does, groups by id and returns its rows",
    strict=True,
)
@pytest.mark.parametrize("group_by", ["id collate ''", "collate(id, '')"])
def test_having_column_grouped_with_empty_collation(cur: snowflake.connector.cursor.SnowflakeCursor, group_by: str):
    cur.execute("create table customers (id varchar)")
    cur.execute("insert into customers values ('a'), ('b'), ('c')")

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(
            f"""select id, case id when 'a' then 'z' when 'b' then 'y' else 'x' end as "id" from customers
            group by {group_by} having id > 'a' order by 1"""
        )

    assert (
        "001104 (42601): SQL compilation error: error line 1 at position 7\n"
        "'CUSTOMERS.ID' in select clause is neither an aggregate nor in the group by clause." in str(excinfo.value)
    )


@pytest.mark.parametrize(
    "sql",
    [
        'select id, -id as "id" from customers group by all',
        'select id + 0, -(id + 0) as "id" from customers group by id + 0',
    ],
)
def test_having_column_not_grouped_by_itself_beside_an_alias_in_other_case_is_not_supported(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str
):
    cur.execute("create table customers (id int)")

    # fakesnow-specific: DuckDB doesn't take GROUP BY ALL or an expression as grouping id, so binds the alias.
    # Snowflake runs GROUP BY ALL, but fails GROUP BY id + 0 with 000979 (42601) [CUSTOMERS.ID] is not a valid
    # group by expression
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(f"{sql} having id > 1")

    assert "not implemented" in str(excinfo.value)


@pytest.mark.parametrize(
    "having",
    ["percentile_cont(0.5) within group (order by id) < 10", "count_if(id > 1) = 2"],
)
def test_aggregate_input_beside_an_alias_in_other_case(cur: snowflake.connector.cursor.SnowflakeCursor, having: str):
    cur.execute("create table customers (id int, val int)")
    cur.execute("insert into customers values (1, 100), (2, 5), (3, 50)")

    cur.execute(f'select sum(val) as "id" from customers having {having}')
    assert cur.fetchall() == [(155.0,)]


def test_correlated_column_beside_an_outer_alias_in_other_case(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int)")
    cur.execute("insert into customers values (1), (2)")
    cur.execute("create table orders (customer_id int)")
    cur.execute("insert into orders values (1), (1)")

    # id is the customers' ID, not the alias "id"
    cur.execute(
        'select -id as "id", (select count(*) from orders where customer_id = id) as cnt from customers order by 1'
    )
    assert cur.fetchall() == [(-2, 0), (-1, 2)]


def test_insert_select_where_column_beside_an_alias_in_other_case(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (id int)")
    cur.execute("insert into customers values (1), (2)")
    cur.execute("create table totals (x int)")

    cur.execute('insert into totals select id * 10 as "id" from customers where id = 2')

    assert cur.execute("select * from totals").fetchall() == [(20,)]


@pytest.mark.parametrize(
    "sql",
    [
        # a CTE's definition sees the CTE itself, so it reads the table it's named like by a qualified name
        'with customers as (select id as "id" from schema1.customers) select "id" from customers order by 1',
        'with customers("id") as (select id from schema1.customers) select "id" from customers order by 1',
        'with a as (select id from customers), customers as (select 2 as "id") select id from a order by 1',
    ],
)
def test_cte_columns_come_from_the_relation_it_can_see(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str):
    cur.execute("create table customers (id int)")
    cur.execute("insert into customers values (1), (2)")

    assert cur.execute(sql).fetchall() == [(1,), (2,)]


@pytest.mark.parametrize(
    "sql,rows",
    [
        ('select customers.* replace (customers.a + 1 as a), orders."a" from customers, orders', [(2, 2, 9)]),
        ('select customers.* exclude (a), orders."a" from customers, orders', [(2, 9)]),
        ('select 10 as "a", * exclude (a) from customers', [(10, 2)]),
    ],
)
def test_star_replace_and_exclude_name_the_star_columns(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str, rows: list
):
    cur.execute("create table customers (a int, b int)")
    cur.execute("insert into customers values (1, 2)")
    cur.execute('create table orders ("a" int)')
    cur.execute("insert into orders values (9)")

    assert cur.execute(sql).fetchall() == rows


def test_cte_chain_reads_the_catalog_a_few_times(
    cur: snowflake.connector.cursor.SnowflakeCursor, monkeypatch: pytest.MonkeyPatch
):
    cur.execute("create table customers (id int)")
    ctes = ", ".join(f"c{i} as (select * from c{i - 1})" for i in range(1, 30))
    sql = f"with c0 as (select * from customers), {ctes} select id from c29"
    reads = 0
    for name, method in list(vars(TableMetadataStore).items()):
        if callable(method) and not name.startswith("_"):

            def counted(*args: object, _method: Callable[..., object] = method, **kwargs: object) -> object:
                nonlocal reads
                reads += 1
                return _method(*args, **kwargs)

            monkeypatch.setattr(TableMetadataStore, name, counted)

    cur.execute(sql)

    assert reads < 20


@pytest.mark.parametrize("lower,upper", [("é", "É"), ("ß", "SS")])
def test_column_names_differing_in_non_ascii_case_are_distinct(
    cur: snowflake.connector.cursor.SnowflakeCursor, lower: str, upper: str
):
    # DuckDB, as Snowflake, matches only ASCII letters regardless of case
    cur.execute(f'create table customers ("{lower}" int, "{upper}" int)')
    cur.execute("insert into customers values (1, 2)")

    assert cur.execute(f'select "{lower}", "{upper}" from customers').fetchall() == [(1, 2)]
    assert cur.execute(f'select c."{upper}" from customers c where c."{lower}" = 1').fetchall() == [(2,)]


@pytest.mark.parametrize(
    "sql,rows",
    [
        (
            'with recursive c(n) as ((select 1 as "n") union all select n + 1 from c where n < 3) select n from c order by n',
            [(1,), (2,), (3,)],
        ),
        (
            'with recursive c(n) as ((select 1 as "n" union all select n + 1 from c where n < 3)) select n from c order by n',
            [(1,), (2,), (3,)],
        ),
        (
            'with recursive c(n) as ((select 1 as "n" union all select 2 as "n") union all select n + 1 from c where n < 4) '
            "select n from c order by n",
            [(1,), (2,), (2,), (3,), (3,), (4,), (4,)],
        ),
        ('with c(n) as ((select 1 as "n")) select n from c', [(1,)]),
        ('select * from ((select 1 as "n")) s(n) where n = 1', [(1,)]),
    ],
)
def test_parenthesised_query_column_names(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str, rows: list):
    # parentheses around a query, or a set operation's branch, keep its column names, and a column list renames them
    assert cur.execute(sql).fetchall() == rows


@pytest.mark.parametrize(
    "sql,name",
    [
        ('with recursive c("n") as ((select 1 as n) union all select n + 1 from c where n < 3) select "n" from c', "N"),
        ('with c("n") as ((select 1 as n)) select n from c', "N"),
        ('with recursive c as ((select 1 as "n") union all select "n" + 1 from c where "n" < 3) select n from c', "N"),
        ('with c as ((select 1 as "n") union all select 2) select n from c', "N"),
        ('select n from ((select 1 as "n") union all select 2)', "N"),
        ('select n from ((select 1 as "n") union all (select 2 as "n")) s', "N"),
        ('select n from (((select 1 as "n")))', "N"),
        ('select s.n from ((select 1 as "n")) s', "S.N"),
        ("with c as ((select * from items)) select ID from c", "ID"),
    ],
)
def test_parenthesised_query_column_name_is_case_sensitive(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str, name: str
):
    cur.execute("create table customers (a int)")
    cur.execute('create table items ("id" int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert (excinfo.value.errno, excinfo.value.sqlstate) == (904, "42000")
    assert f"invalid identifier '{name}'" in str(excinfo.value)


def test_doubly_parenthesised_join_using_column_name_is_case_sensitive(
    cur: snowflake.connector.cursor.SnowflakeCursor,
):
    cur.execute("create table customers (a int)")
    cur.execute("create table orders (a int, id int)")
    cur.execute('create table items ("id" int)')

    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute("select * from customers join ((orders join items using (id))) on customers.a = orders.a")

    assert "002004 (42601): SQL compilation error:\nInvalid identifier ID" in str(excinfo.value)


def test_union_by_name_with_a_parenthesised_branch_differing_in_case_is_not_supported(
    cur: snowflake.connector.cursor.SnowflakeCursor,
):
    # fakesnow-specific: Snowflake keeps "n" and N apart, [(1, None), (None, 2)], DuckDB matches them by name
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute('select 1 as "n" union all by name ((select 2 as n))')

    assert "not implemented" in str(excinfo.value)


# DuckDB 2.0.1 fails to parse a parenthesised table, eg: SELECT * FROM (t), or (VALUES (1)) AS _(column1),
# which fakesnow passes on as written
_PARENTHESISED_TABLE_NEEDS_DUCKDB_2_0_0 = pytest.mark.skipif(
    duckdb.__version__ != "2.0.0", reason="DuckDB 2.0.1 fails to parse SELECT * FROM (t), as on main"
)


@pytest.fixture
def _parenthesised_tables(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table customers (a int)")
    cur.execute("insert into customers values (1)")
    cur.execute("create table orders (a int, id int)")
    cur.execute("insert into orders values (1, 1)")
    cur.execute('create table items ("id" int)')
    cur.execute("insert into items values (1)")


@pytest.mark.parametrize(
    "sql,rows",
    [
        # UNION BY NAME adds the right side's columns the left side doesn't have
        ('select "b" as b from (select 1 as "a" union all by name select 2 as "b") where "b" > 0', [(2,)]),
        (
            'select "b" as b, * from (select 1 as "a" union all by name select 2 as "b") group by 2, 3 having "b" > 0',
            [(2, None, 2)],
        ),
        # parentheses around a FROM entry, or joins, hold the columns a star expands to
        ('select "id" as id, * from (items cross join customers) group by 2, 3 having "id" > 0', [(1, 1, 1)]),
        (
            'select "id" as id, * from (customers join items on customers.a = items."id") group by 2, 3 having "id" > 0',
            [(1, 1, 1)],
        ),
        (
            'select "n" as n, * from (customers cross join (values (1)) v("n")) group by 2, 3 having "n" > 0',
            [(1, 1, 1)],
        ),
        pytest.param(
            'select "id" as id, * from (items) group by 2 having "id" > 0',
            [(1, 1)],
            marks=_PARENTHESISED_TABLE_NEEDS_DUCKDB_2_0_0,
        ),
        pytest.param(
            'select "n" as n, * from ((values (1))) v("n") group by 2 having "n" > 0',
            [(1, 1)],
            marks=_PARENTHESISED_TABLE_NEEDS_DUCKDB_2_0_0,
        ),
        ('with c as (select ("id") from items) select "id" from c', [(1,)]),
    ],
)
@pytest.mark.usefixtures("_parenthesised_tables")
def test_union_by_name_and_parenthesised_source_columns(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str, rows: list
):
    assert cur.execute(sql).fetchall() == rows


@pytest.mark.parametrize(
    "sql,error",
    [
        ('select m from (select 1 as "n" union all by name select 2 as "m")', (904, "invalid identifier 'M'")),
        ('select 1 as "n" union all by name select 2 as "m" order by m', (904, "invalid identifier 'M'")),
        (
            'select * exclude (m) from (select 1 as "n" union all by name select 2 as "m")',
            (1431, "column 'M' does not exist"),
        ),
        (
            'select * from (select 1 as "n" union all by name select 2 as "m") u join (select 2 as m) v using (m)',
            (2004, "Invalid identifier M"),
        ),
        (
            'update customers set a = m from (select 1 as "n" union all by name select 2 as "m") u',
            (904, "invalid identifier 'M'"),
        ),
        ("select * from (orders join items using (id))", (2004, "Invalid identifier ID")),
        ("select * from orders join (items) using (id)", (2004, "Invalid identifier ID")),
        ("select * from (items) t join orders using (id)", (2004, "Invalid identifier ID")),
        ("with c as (select * from (items)) select id from c", (904, "invalid identifier 'ID'")),
        ("with c as (select items.* from (items)) select id from c", (904, "invalid identifier 'ID'")),
        ("select t.id from (items) t", (904, "invalid identifier 'T.ID'")),
        ("update customers set a = id from (items)", (904, "invalid identifier 'ID'")),
        ("delete from customers using (orders join items using (id))", (2004, "Invalid identifier ID")),
        (
            "merge into customers using (items) t on customers.a = t.id when matched then update set a = 2",
            (904, "invalid identifier 'T.ID'"),
        ),
        ('with c as (select ("id") from items) select id from c', (904, "invalid identifier 'ID'")),
    ],
)
@pytest.mark.usefixtures("_parenthesised_tables")
def test_union_by_name_and_parenthesised_source_column_names_are_case_sensitive(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str, error: tuple
):
    errno, message = error
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert excinfo.value.errno == errno
    assert message in str(excinfo.value)


@pytest.mark.parametrize(
    "sql",
    [
        # Snowflake keeps "m" and M apart, and returns three columns
        '(select 1 as "n" union all by name select 2 as "m") union all by name select 3 as m',
        # Snowflake matches no column by name, so cross joins: [(1, 1, 1)]
        "select * from (orders natural join items)",
        "select * from orders natural join (items)",
        # Snowflake joins on N alone: [(2, 1)]
        'select * from (select 1 as "n", 2 as n) a natural join (select 2 as n) b',
    ],
)
@pytest.mark.usefixtures("_parenthesised_tables")
def test_matching_parenthesised_columns_by_name_across_cases_is_not_supported(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str
):
    # fakesnow-specific: DuckDB matches columns differing only in case by name
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert "not implemented" in str(excinfo.value)


@pytest.fixture
def _nested_join_tables(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    for table, column in [("customers", "a"), ("items", '"id"'), ("t1", "c1"), ("t2", "c2"), ("tb", '"b"')]:
        cur.execute(f"create table {table} ({column} int)")
        cur.execute(f"insert into {table} values (1)")
    cur.execute("create table orders (a int, id int)")
    cur.execute("insert into orders values (1, 1)")


@pytest.mark.parametrize(
    "sql,rows",
    [
        # joins sqlglot hangs on the parentheses around a group, or on a derived table, eg: ((t1 JOIN t2) JOIN t3)
        ('select "b" as b, * from ((t1 cross join t2) cross join tb) group by 2, 3, 4 having "b" > 0', [(1, 1, 1, 1)]),
        ('select "b" as b, tb.* from ((t1 cross join t2) cross join tb) group by 2 having "b" > 0', [(1, 1)]),
        (
            'select "n" as n, * from ((select 1 a) s cross join (select 2 as "n") t) group by 2, 3 having "n" > 0',
            [(2, 1, 2)],
        ),
        # an ORDER BY on parentheses around a query isn't checked
        ("select * from items where 1 in ((select 1 as id) order by id)", [(1,)]),
        ("select ((select 1 as id) order by id limit 1) from items", [(1,)]),
        ("select * from items where exists ((select 1 as id) order by id)", [(1,)]),
        ("select * from items where 1 = any ((select 1 as id) order by id)", [(1,)]),
        ('select "id" as id from items where 1 in ((select 1 as id) order by id)', [(1,)]),
        # a source without a name, eg: VALUES or a table function in parentheses without an alias, isn't known
        pytest.param(
            'select column1 as "column1" from ((values (1))) where column1 > 0',
            [(1,)],
            marks=_PARENTHESISED_TABLE_NEEDS_DUCKDB_2_0_0,
        ),
        pytest.param(
            'select column1 as "column1" from ((values (1))) order by column1',
            [(1,)],
            marks=_PARENTHESISED_TABLE_NEEDS_DUCKDB_2_0_0,
        ),
        pytest.param(
            'select column1 as "column1", * from ((values (1))) group by 2 having column1 > 0',
            [(1, 1)],
            marks=_PARENTHESISED_TABLE_NEEDS_DUCKDB_2_0_0,
        ),
        pytest.param(
            "select value as \"value\" from (table(flatten(input => parse_json('[1]')))) where value is not null",
            [("1",)],
            marks=_PARENTHESISED_TABLE_NEEDS_DUCKDB_2_0_0,
        ),
        # only a column or an alias names a column, so 'a' or CAST("a" AS INT) doesn't stand for A
        ("select a from (select ('a'), 1 as a)", [(1,)]),
        ("select a from (select 'a', 1 as a)", [(1,)]),
        ("select a from (select ('a') union all by name select 1 as a)", [(None,), (1,)]),
        ('select a from (select cast("a" as int), 1 as a from (select 1 as "a"))', [(1,)]),
        ("select a from (select 'a' || 'b', 1 as a)", [(1,)]),
    ],
)
@pytest.mark.usefixtures("_nested_join_tables")
def test_column_case_where_the_structure_is_not_known(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str, rows: list
):
    assert cur.execute(sql).fetchall() == rows


@pytest.mark.parametrize(
    "sql,error",
    [
        (
            "select * from ((orders join customers on orders.a = customers.a) join items using (id))",
            (2004, "Invalid identifier ID"),
        ),
        (
            "with c as (select * from ((t1 cross join t2) cross join tb)) select b from c",
            (904, "invalid identifier 'B'"),
        ),
        ("update customers set a = b from ((t1 cross join t2) cross join tb)", (904, "invalid identifier 'B'")),
        ("delete from customers using ((t1 cross join t2) cross join tb) where b = 1", (904, "invalid identifier 'B'")),
        ("select * from ((select 1 as id) a join items using (id))", (2004, "Invalid identifier ID")),
    ],
)
@pytest.mark.usefixtures("_nested_join_tables")
def test_nested_parenthesised_join_column_name_is_case_sensitive(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str, error: tuple
):
    errno, message = error
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert excinfo.value.errno == errno
    assert message in str(excinfo.value)


@pytest.mark.parametrize(
    "sql,rows",
    [
        ('update items set "id" = 2 where 1 in ((select 1 as id) order by id)', [(2,)]),
        ("delete from items where 1 in ((select 1 as id) order by id)", []),
    ],
)
@pytest.mark.usefixtures("_nested_join_tables")
def test_dml_beside_an_order_by_on_a_parenthesised_query(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str, rows: list
):
    cur.execute(sql)

    assert cur.execute('select "id" from items').fetchall() == rows


@pytest.fixture
def _unmodelled_shape_tables(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    for sql in [
        'create table t (id int, "val" int, "other" int)',
        "insert into t values (1, 10, 20)",
        "create table tp2 (id int, k varchar, v int)",
        "insert into tp2 values (1, 'a', 10)",
        "create table tu (x int)",
        "insert into tu values (1)",
        *(f"create table {name} ({column} int)" for name, column in [("s", "a"), ("u", "b"), ("v", "c"), ("t1", "a")]),
        *(f"insert into {name} values (1)" for name in ["s", "u", "v", "t1"]),
        "create table t2 (a int)",
        "insert into t2 values (1)",
        'create table t3 ("a" int)',
        "insert into t3 values (2)",
    ]:
        cur.execute(sql)


@pytest.mark.parametrize(
    "sql,rows",
    [
        # a column named by an expression, eg: LOWER('X'), whose name isn't worked out, so nothing beside it is judged
        ("SELECT \"LOWER('X')\" AS \"lower('x')\" FROM (SELECT lower('X')) WHERE \"LOWER('X')\" = 'x'", [("x",)]),
        ("SELECT * EXCLUDE (\"LOWER('X')\") FROM (SELECT lower('X'), 1 AS \"lower('x')\")", [(1,)]),
        (
            "SELECT * FROM (SELECT lower('X'), 1 AS \"lower('x')\") s JOIN (SELECT 'x' AS \"LOWER('X')\") u "
            "USING (\"LOWER('X')\")",
            [("x", 1)],
        ),
        ('select "SQRT(4)" from (select sqrt(4), 9 as "sqrt(4)")', [(2.0,)]),
        # a GROUP BY ordinal past a star whose columns aren't known isn't resolved, so HAVING isn't judged
        (
            'select s."id" as id, t.* ilike \'x%\', s."id" as grouped from (select 1 as "id") s '
            'cross join (select 2 as x) t group by 2, 3 having "id" > 0',
            [(1, 2, 1)],
        ),
        # PIVOT and UNPIVOT aren't modelled
        (
            'SELECT id, val, col FROM (SELECT id, "val", "other" FROM t) UNPIVOT (val FOR col IN ("val", "other")) '
            "ORDER BY col",
            [(1, 20, "other"), (1, 10, "val")],
        ),
        (
            "SELECT \"'a'\" AS \"'A'\" FROM (SELECT id, k, v FROM tp2) PIVOT (SUM(v) FOR k IN ('a')) WHERE \"'a'\" > 0",
            [(10,)],
        ),
        # a JOIN's ON sees the sources joined so far in its comma separated FROM item
        ('SELECT s.a FROM s JOIN u ON a = b JOIN (SELECT 2 AS "a", 1 AS c) v2 ON u.b = v2.c', [(1,)]),
        ("SELECT s.a FROM t3, s JOIN u ON a = b", [(1,)]),
        # USING applies to the comma separated FROM item it's in
        ('SELECT t1.a, t3."a" FROM t3, t1 JOIN t2 USING (a)', [(1, 2)]),
    ],
)
@pytest.mark.usefixtures("_unmodelled_shape_tables")
def test_column_case_beside_shapes_not_modelled(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str, rows: list):
    assert cur.execute(sql).fetchall() == rows


@pytest.mark.parametrize(
    "sql", ['with c(n) as ((values (1))) select "n" from c', 'with c("n") as ((values (1))) select n from c']
)
def test_values_as_a_cte_body_is_not_checked(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str):
    # Snowflake rejects VALUES as a CTE's body with 001003 (42000) syntax error, as DuckDB does here
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert (excinfo.value.errno, excinfo.value.sqlstate) == (1003, "42000")


@pytest.mark.usefixtures("_unmodelled_shape_tables")
def test_update_from_joins_on_their_own_columns(cur: snowflake.connector.cursor.SnowflakeCursor):
    # a JOIN's ON in an UPDATE's FROM isn't checked
    cur.execute("UPDATE tu SET x = 2 FROM s JOIN u ON a = b JOIN v ON u.b = v.c")

    assert cur.execute("select x from tu").fetchall() == [(2,)]


def test_column_names_match_their_own_case_and_aliases(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table customers ("id" int, name varchar)')
    cur.execute("insert into customers (\"id\", NAME) values (1, 'a')")

    cur.execute('select "id" as id, Name from customers order by ID')
    assert cur.fetchall() == [(1, "a")]

    cur.execute('with c as (select "id" as id from customers) select c.id from c where Id = 1')
    assert cur.fetchall() == [(1,)]


@pytest.mark.parametrize(
    "sql",
    [
        'with c(id) as (select 1 as "id") select id from c',
        'select id from (select 1 as "id") c(id)',
        'with c("id") as (select 1 as id) select "id" from c',
    ],
)
def test_column_list_names_the_columns(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str):
    cur.execute(sql)
    assert cur.fetchall() == [(1,)]


@pytest.mark.parametrize(
    ("sql", "identifier"),
    [
        ('with c(id) as (select 1 as "id") select "id" from c', '"id"'),
        ('with c("id") as (select 1 as id) select id from c', "ID"),
    ],
)
def test_column_list_name_is_case_sensitive(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str, identifier: str):
    with pytest.raises(ProgrammingError) as excinfo:
        cur.execute(sql)

    assert f"invalid identifier '{identifier}'" in str(excinfo.value)


def test_timestamp_ltz_with_precision(cur: snowflake.connector.cursor.SnowflakeCursor):
    # snowflake accepts a precision on TIMESTAMP_LTZ, duckdb's TIMESTAMPTZ does not
    cur.execute("CREATE TABLE example (ts TIMESTAMP_LTZ(9))")
    cur.execute("INSERT INTO example VALUES ('2026-09-13 01:02:03+09:00')")

    cur.execute("SELECT ts FROM example")
    assert cur.fetchall() == [(datetime.datetime(2026, 9, 12, 16, 2, 3, tzinfo=pytz.utc),)]


def test_use_role_and_warehouse(cur: snowflake.connector.cursor.SnowflakeCursor):
    # duckdb has no roles or warehouses, but clients still issue these on connect, so
    # they succeed without changing the current database or schema
    for sql in ['use role "duckdb"', "use role analyst", "use warehouse compute_wh"]:
        cur.execute(sql)
        assert cur.fetchall() == [("Statement executed successfully.",)]

    cur.execute("select current_database(), current_schema()")
    assert cur.fetchall() == [("DB1", "SCHEMA1")]


def test_use_invalid_schema(_fakesnow: None):
    # database will be created but not schema
    with snowflake.connector.connect(database="marts") as conn, conn.cursor() as cur:
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as _:
            cur.execute("use schema this_does_not_exist")

        # assert (
        #     "002043 (02000): SQL compilation error:\nObject does not exist, or operation cannot be performed."
        #     in str(excinfo.value)
        # )

        # invalid schema doesn't get set on the connection
        assert not conn.schema

        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            cur.execute("create table foobar (i int)")

        assert (
            "090106 (22000): Cannot perform CREATE TABLE. This session does not have a current schema. Call 'USE SCHEMA', or use a qualified name."
            in str(excinfo.value)
        )


# Snowflake SQL variables: https://docs.snowflake.com/en/sql-reference/session-variables#using-variables-in-sql
#
# Variables are scoped to the session (Eg. The connection, not the cursor)
# [x] Simple scalar variables: SET var1 = 1;
# [x] Unset variables: UNSET var1;
# [x] Simple SQL expression variables: SET INCREMENTAL_DATE = DATEADD( 'DAY', -7, CURRENT_DATE());
# [x] Basic use of variables in SQL using $ syntax: SELECT $var1;
# [ ] Multiple variables: SET (var1, var2) = (1, 'hello');
# [ ] Variables set via 'properties' on the connection https://docs.snowflake.com/en/sql-reference/session-variables#setting-variables-on-connection
# [ ] Using variables via the IDENTIFIER function: INSERT INTO IDENTIFIER($my_table_name) (i) VALUES (42);
# [ ] Session variable functions: https://docs.snowflake.com/en/sql-reference/session-variables#session-variable-functions
def test_variables(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute("SET var1 = 1;")
        cur.execute("SET var2 = 'hello';")
        cur.execute("SET var3 = DATEADD( 'DAY', -7, '2024-10-09');")

        cur.execute("select $var1, $var2, $var3;")
        assert cur.fetchall() == [(1, "hello", datetime.datetime(2024, 10, 2, 0, 0))]

        cur.execute("CREATE TABLE example (id int, name varchar);")
        cur.execute("INSERT INTO example VALUES (10, 'hello'), (20, 'world');")
        cur.execute("select id, name from example where name = $var2;")
        assert cur.fetchall() == [(10, "hello")]

        cur.execute("UNSET var3;")
        with pytest.raises(
            snowflake.connector.errors.ProgrammingError, match=re.escape("Session variable '$VAR3' does not exist")
        ):
            cur.execute("select $var3;")

    # variables are scoped to the session, so they should be available in a new cursor.
    with conn.cursor() as cur:
        cur.execute("select $var1, $var2")
        assert cur.fetchall() == [(1, "hello")]

    # but not in a new connection.
    with (
        snowflake.connector.connect() as conn,
        conn.cursor() as cur,
        pytest.raises(
            snowflake.connector.errors.ProgrammingError, match=re.escape("Session variable '$VAR1' does not exist")
        ),
    ):
        cur.execute("select $var1;")


def test_numeric_aggs_varchar_implicit_cast(dcur: snowflake.connector.cursor.DictCursor):
    """Snowflake implicitly casts VARCHAR to numeric for numeric aggregate functions."""
    dcur.execute("CREATE TABLE t_varchar_agg (amount VARCHAR)")
    dcur.execute("INSERT INTO t_varchar_agg VALUES ('100'), ('200'), ('300')")
    dcur.execute(
        """
        SELECT
            SUM(amount),
            AVG(amount),
            VARIANCE(amount),
            STDDEV(amount),
            STDDEV_SAMP(amount),
            STDDEV_POP(amount),
            VARIANCE_POP(amount),
            MEDIAN(amount)
        FROM t_varchar_agg
        """
    )
    row = dcur.fetchone()
    assert row is not None
    assert list(row) == [
        "SUM(AMOUNT)",
        "AVG(AMOUNT)",
        "VARIANCE(AMOUNT)",
        "STDDEV(AMOUNT)",
        "STDDEV_SAMP(AMOUNT)",
        "STDDEV_POP(AMOUNT)",
        "VARIANCE_POP(AMOUNT)",
        "MEDIAN(AMOUNT)",
    ]
    assert row["SUM(AMOUNT)"] == 600.0
    assert row["AVG(AMOUNT)"] == 200.0
    assert row["VARIANCE(AMOUNT)"] == 10000.0
    assert row["STDDEV(AMOUNT)"] == 100.0
    assert row["STDDEV_SAMP(AMOUNT)"] == 100.0
    assert row["STDDEV_POP(AMOUNT)"] == 81.64965809277261
    assert row["VARIANCE_POP(AMOUNT)"] == 6666.666666666667
    assert row["MEDIAN(AMOUNT)"] == 200.0


def test_insert_overwrite(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("CREATE TABLE example (a INT)")
    dcur.execute("INSERT INTO example VALUES (1), (2)")

    dcur.execute("INSERT OVERWRITE INTO example SELECT 3")
    # only the inserted rows are counted, not the truncated ones
    assert dcur.fetchall() == [{"number of rows inserted": 1}]

    dcur.execute("SELECT a FROM example")
    assert dcur.fetchall() == [{"A": 3}]
