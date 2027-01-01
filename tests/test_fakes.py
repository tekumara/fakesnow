# ruff: noqa: E501

from __future__ import annotations

import datetime
import re
import tempfile
from decimal import Decimal

import pytest
import pytz
import snowflake.connector
import snowflake.connector.cursor
from snowflake.connector.errors import ProgrammingError

import fakesnow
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
    assert dcur.execute("alter table table1 alter id comment 'column comment'").fetchall() == [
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

    dcur.execute(
        "SELECT id, ARRAY_AGG(amount) WITHIN GROUP (ORDER BY amount DESC) amounts FROM table1 GROUP BY id ORDER BY id"
    )
    rows = dcur.fetchall()

    assert dindent(rows) == [
        {"ID": 1, "AMOUNTS": "[\n  30,\n  20,\n  10\n]"},
        {"ID": 2, "AMOUNTS": "[\n  50,\n  40\n]"},
    ]

    dcur.execute(
        "SELECT id, ARRAY_AGG(amount) WITHIN GROUP (ORDER BY amount ASC) amounts FROM table1 GROUP BY id ORDER BY id"
    )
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


@pytest.mark.parametrize(
    ("part", "expected"),
    [
        ("year", datetime.date(2024, 1, 1)),
        ("month", datetime.date(2024, 5, 1)),
        ("week", datetime.date(2024, 5, 6)),
        ("day", datetime.date(2024, 5, 9)),
        ("hour", datetime.date(2024, 5, 9)),
    ],
)
def test_date_trunc_date(cur: snowflake.connector.cursor.SnowflakeCursor, part: str, expected: datetime.date):
    # see https://docs.snowflake.com/en/sql-reference/functions/date_trunc#examples
    # Snowflake also tests the hour alias 'hh' with a DATE in snowpark-python's
    # tests/integ/scala/test_function_suite.py::test_date_trunc.
    cur.execute(f"select date_trunc('{part}', mydate) from (select '2024-05-09'::date as mydate)")
    assert cur.fetchall() == [(expected,)]
    assert cur.description
    assert cur.description[0].type_code == 3  # DATE


@pytest.mark.parametrize(
    ("part", "expected"),
    [("month", datetime.datetime(2024, 5, 1)), ("hour", datetime.datetime(2024, 5, 9, 8))],
)
def test_date_trunc_timestamp(cur: snowflake.connector.cursor.SnowflakeCursor, part: str, expected: datetime.datetime):
    cur.execute(
        f"select date_trunc('{part}', mytimestamp) from (select '2024-05-09 08:50:57.891'::timestamp_ntz as mytimestamp)"
    )
    assert cur.fetchall() == [(expected,)]
    assert cur.description
    assert cur.description[0].type_code == 8  # TIMESTAMP_NTZ


def test_date_trunc_date_null(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select date_trunc('month', NULL::date)")
    assert cur.fetchall() == [(None,)]
    assert cur.description
    assert cur.description[0].type_code == 3  # DATE


@pytest.mark.parametrize("sql", ["date_trunc('month', NULL)", "trunc(NULL, 'month')"])
def test_date_trunc_untyped_null(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str):
    # An untyped NULL isn't a DATE; Snowflake describes the result as TEXT.
    cur.execute(f"select {sql} as d")
    assert cur.fetchall() == [(None,)]
    assert cur.description
    assert cur.description[0].name == "D"
    assert cur.description[0].type_code == 2  # TEXT


@pytest.mark.parametrize("star", ["*", "example.*"])
def test_date_trunc_star_replace(cur: snowflake.connector.cursor.SnowflakeCursor, star: str):
    cur.execute(
        f"select {star} replace (date_trunc('month', d) as d) from (select '2024-05-09'::date as d, 42 as n) as example"
    )
    assert cur.fetchall() == [(datetime.date(2024, 5, 1), 42)]
    assert cur.description
    assert [d.name for d in cur.description] == ["D", "N"]


@pytest.mark.parametrize(
    "sql",
    [
        "date_trunc('month', d)",
        "date_trunc('month', cast(d as date))",
        "trunc(d, 'month')",
        "trunc(trunc(d, 'month'), 'year')",
        "date_trunc('month', NULL)",
        "trunc(NULL, 'month')",
        "date_trunc('month', NULL) = d",
    ],
)
def test_date_trunc_column_name(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str):
    cur.execute(f"select {sql} from (select '2024-05-09'::date as d)")
    assert cur.description
    assert cur.description[0].name == sql.upper()


def test_date_trunc_untyped_null_distinct_columns(cur: snowflake.connector.cursor.SnowflakeCursor):
    # Rewriting both projections to an unaliased NULL loses a column when fetching rows.
    cur.execute("select date_trunc('month', NULL), trunc(NULL, 'month'), date_trunc('hour', NULL)")
    assert cur.fetchall() == [(None, None, None)]


def test_date_trunc_untyped_null_coalesce(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select coalesce(date_trunc('month', NULL), '2024-05-09'::date) as d")
    assert cur.fetchall() == [(datetime.date(2024, 5, 9),)]
    assert cur.description
    assert cur.description[0].type_code == 3  # DATE


def test_date_trunc_date_nested(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select date_trunc('year', date_trunc('month', d)) from (select '2024-05-09'::date as d)")
    assert cur.fetchall() == [(datetime.date(2024, 1, 1),)]
    assert cur.description
    assert cur.description[0].type_code == 3  # DATE


def test_date_trunc_date_subquery(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select date_trunc('month', (select max(d) from (select '2024-05-09'::date as d)))")
    assert cur.fetchall() == [(datetime.date(2024, 5, 1),)]


def test_date_trunc_date_no_database():
    with fakesnow.patch(), snowflake.connector.connect() as conn:
        cur = conn.cursor()
        cur.execute("select date_trunc('month', current_date()), current_date()")
        row = cur.fetchone()
        assert row is not None
        truncated, today = row
        assert truncated == today.replace(day=1)
        assert cur.description
        assert cur.description[0].type_code == 3  # DATE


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


def test_error_not_null(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (a int not null)")

    with pytest.raises(snowflake.connector.errors.IntegrityError) as excinfo:
        cur.execute("insert into example values (null)")

    assert excinfo.value.errno == 100072
    assert excinfo.value.sqlstate == "22000"


def test_error_duplicate_unique_key(cur: snowflake.connector.cursor.SnowflakeCursor):
    # snowflake enforces unique keys on hybrid tables only
    cur.execute("create hybrid table example (id int primary key, code varchar unique)")
    cur.execute("insert into example values (1, 'a')")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("insert into example values (2, 'a')")

    assert excinfo.value.errno == 200006
    assert excinfo.value.sqlstate == "22000"


def test_error_duplicate_primary_key(cur: snowflake.connector.cursor.SnowflakeCursor):
    # snowflake enforces primary keys on hybrid tables only
    cur.execute("create hybrid table example (id int primary key, code varchar)")
    cur.execute("insert into example values (1, 'a')")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("insert into example values (1, 'b')")

    assert excinfo.value.errno == 200001
    assert excinfo.value.sqlstate == "22000"


def test_floats_are_64bit(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create or replace table example (f float, f4 float4, f8 float8, d double, r real)")
    cur.execute("insert into example values (1.23, 1.23, 1.23, 1.23, 1.23)")
    cur.execute("select * from example")
    # 32 bit floats will return 1.2300000190734863 rather than 1.23
    assert cur.fetchall() == [(1.23, 1.23, 1.23, 1.23, 1.23)]


def test_haversine(cur: snowflake.connector.cursor.SnowflakeCursor):
    # San Francisco (37.7749, -122.4194) to Los Angeles (34.0522, -118.2437) ~ 559 km
    cur.execute("SELECT ROUND(HAVERSINE(37.7749, -122.4194, 34.0522, -118.2437), 0)")
    assert cur.fetchone() == (559.0,)

    # same point -> 0 km
    cur.execute("SELECT HAVERSINE(0, 0, 0, 0)")
    assert cur.fetchone() == (0.0,)


def test_hex_decode_binary(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("SELECT HEX_DECODE_BINARY('EDF1439075A83A447FB8B630DDC9C8DE')")
    assert cur.fetchall() == [(bytearray(b"\xed\xf1C\x90u\xa8:D\x7f\xb8\xb60\xdd\xc9\xc8\xde"),)]


def test_hex_string(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("SELECT x'48656C6C6F'")
    assert cur.fetchone() == (bytearray(b"Hello"),)

    # binary parameters are converted to X'...' literals
    cur.execute("SELECT %s", (b"Hello",))
    assert cur.fetchone() == (bytearray(b"Hello"),)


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


@pytest.mark.parametrize(
    ("part", "expected"),
    [
        ("year", datetime.date(2024, 1, 1)),
        ("month", datetime.date(2024, 5, 1)),
        ("day", datetime.date(2024, 5, 9)),
        ("hour", datetime.date(2024, 5, 9)),
    ],
)
def test_trunc_date(cur: snowflake.connector.cursor.SnowflakeCursor, part: str, expected: datetime.date):
    # see https://docs.snowflake.com/en/sql-reference/functions/trunc2#examples
    cur.execute(f"select trunc(mydate, '{part}') from (select '2024-05-09'::date as mydate)")
    assert cur.fetchall() == [(expected,)]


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


def test_trim_one_side(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select ltrim('  a  '), rtrim('  a  ')")
    assert cur.fetchall() == [("a  ", "  a")]


def test_trim_characters(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select ltrim('#000000123', '0#'), rtrim('$125.00', '0.'), trim('*-*ABC-*-', '*-')")
    assert cur.fetchall() == [("123", "$125", "ABC")]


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


@pytest.mark.parametrize(
    "name",
    [
        "all",
        "by",
        "check",
        "column",
        "create",
        "group",
        "ilike",
        "in",
        "is",
        "order",
        "qualify",
        "some",
        "table",
        "tablesample",
        "to",
    ],
)
def test_unquoted_column_name_reserved_by_snowflake(cur: snowflake.connector.cursor.SnowflakeCursor, name: str):
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute(f"create table example ({name} int)")
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (1003, "42000")


@pytest.mark.parametrize("name", ["any", "null", "unique"])
def test_unquoted_table_name_reserved_by_snowflake(cur: snowflake.connector.cursor.SnowflakeCursor, name: str):
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute(f"create table {name} (x int)")
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (1003, "42000")


@pytest.mark.parametrize(
    "query",
    [
        "select count(*) as rows from example",
        "select * from (values (1)) as rows(x)",
        "create table rows (x int)",
    ],
)
def test_unquoted_rows_reserved_by_snowflake(cur: snowflake.connector.cursor.SnowflakeCursor, query: str):
    if "from example" in query:
        cur.execute("create table example (id int)")
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute(query)
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (1003, "42000")


def test_quoted_rows_alias_allowed(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (id int)")
    cur.execute('select count(*) as "ROWS" from example')
    assert cur.fetchall() == [(0,)]


def test_rows_window_frame_allowed(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table example (id int)")
    cur.execute("select sum(id) over (order by id rows between unbounded preceding and current row) from example")
    assert cur.fetchall() == []


def test_identifier_reserved_table_qualifier(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute('create table "GROUP" (x int)')
    cur.execute('insert into "GROUP" values (7)')
    cur.execute("""select identifier('group.x') from "GROUP" """)
    assert cur.fetchall() == [(7,)]


def test_identifier_reserved_table_name(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table identifier('group') (x int)")
    cur.execute("insert into identifier('group') values (7)")
    cur.execute("select x from identifier('group')")
    assert cur.fetchall() == [(7,)]


def test_identifier_table_rejects_reserved_column_name(cur: snowflake.connector.cursor.SnowflakeCursor):
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("create table identifier('example') (qualify int)")
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (1003, "42000")


def test_identifier_table_alias(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table a (id int)")
    cur.execute("insert into a values (1), (2)")
    cur.execute("select e.id from identifier('a') e order by id")
    assert cur.fetchall() == [(1,), (2,)]


@pytest.mark.parametrize(
    ("dml", "expected"),
    [
        pytest.param(
            "update target set val = 'new' from identifier('a') join b on a.id = b.id where target.id = a.id",
            [(1, "new"), (2, "orig")],
            id="update-from-join",
        ),
        pytest.param(
            "delete from target using identifier('a') join b on a.id = b.id where target.id = a.id",
            [(2, "orig")],
            id="delete-using-join",
        ),
    ],
)
def test_identifier_dml_preserves_join(
    cur: snowflake.connector.cursor.SnowflakeCursor,
    dml: str,
    expected: list[tuple[int, str]],
):
    cur.execute("create table target (id int, val varchar)")
    cur.execute("insert into target values (1, 'orig'), (2, 'orig')")
    cur.execute("create table a (id int)")
    cur.execute("insert into a values (1), (2)")
    cur.execute("create table b (id int)")
    cur.execute("insert into b values (1)")

    cur.execute(dml)
    cur.execute("select * from target order by id")
    assert cur.fetchall() == expected


def test_identifier_join_resolves_nested_identifier(_fakesnow: None):
    with (
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("create table target (id int, val varchar)")
        cur.execute("insert into target values (1, 'orig'), (2, 'orig')")
        cur.execute("create table a (id int)")
        cur.execute("insert into a values (1), (2)")
        cur.execute("create table b (id int)")
        cur.execute("insert into b values (1)")

        cur.execute(
            "update target set val = 'new' from identifier(?) join identifier(?) on a.id = b.id where target.id = a.id",
            ("a", "b"),
        )
        cur.execute("select * from target order by id")
        assert cur.fetchall() == [(1, "new"), (2, "orig")]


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


def test_numeric_aggs_distinct(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("CREATE TABLE t_distinct_agg (n INT)")
    dcur.execute("INSERT INTO t_distinct_agg VALUES (1), (1), (2)")
    dcur.execute("SELECT SUM(DISTINCT n) AS s_distinct FROM t_distinct_agg")
    assert dcur.fetchone() == {"S_DISTINCT": 3}


def test_sum_returns_int(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("SELECT SUM(x) FROM (SELECT 1 as x)")
    row = cur.fetchone()
    assert row == (1,)
    assert isinstance(row[0], int)


def test_sum_fetch_pandas_int64(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("SELECT SUM(x) FROM (SELECT 1 as x)")
    df = cur.fetch_pandas_all()
    assert df.iloc[:, 0].dtype == "int64"


def test_median_even_int_rows(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("SELECT MEDIAN(column1::INT) FROM VALUES (1), (2)")
    assert cur.fetchone() == (1.5,)


def test_percentile_cont_int(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("SELECT PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY column1::INT) FROM VALUES (1), (2)")
    assert cur.fetchone() == (1.25,)


def test_numeric_aggs_decimal_precision(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("CREATE TABLE t_dec_agg (d DECIMAL(20, 10))")
    dcur.execute("INSERT INTO t_dec_agg VALUES (100000000.0000000001), (123456789.9876543209), (0.0000000000)")
    dcur.execute("SELECT SUM(d) AS s_decimal FROM t_dec_agg")
    assert dcur.fetchone() == {"S_DECIMAL": Decimal("223456789.9876543210")}


def test_numeric_aggs_variant_numeric_string(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("""SELECT SUM(PARSE_JSON('"123"')) AS s_variant""")
    assert dcur.fetchone() == {"S_VARIANT": 123.0}


def test_numeric_agg_window_with_alias(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("CREATE TABLE t_win_agg (k INT, amount VARCHAR)")
    dcur.execute("INSERT INTO t_win_agg VALUES (1, '10'), (1, '20')")
    dcur.execute("SELECT SUM(amount) OVER (PARTITION BY k) AS s FROM t_win_agg")
    assert dcur.fetchall() == [{"S": 30.0}, {"S": 30.0}]


def test_insert_overwrite(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("CREATE TABLE example (a INT)")
    dcur.execute("INSERT INTO example VALUES (1), (2)")

    dcur.execute("INSERT OVERWRITE INTO example SELECT 3")
    # only the inserted rows are counted, not the truncated ones
    assert dcur.fetchall() == [{"number of rows inserted": 1}]

    dcur.execute("SELECT a FROM example")
    assert dcur.fetchall() == [{"A": 3}]


def test_ctas_star_duckdb_dialect_and_params(_fakesnow: None) -> None:
    with (
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("CREATE TABLE src (x INT, y VARCHAR)")
        cur.execute("INSERT INTO src VALUES (1, 'a'), (2, 'b')")
        cur.execute(
            "CREATE TABLE dst (a INT, b VARCHAR) AS SELECT * FROM src WHERE TRY_PARSE_JSON('{}') IS NOT NULL AND x = ?",
            [2],
        )
        cur.execute("SELECT a, b FROM dst")
        assert cur.fetchall() == [(2, "b")]


def test_ctas_star_missing_source_raises_programming_error(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("CREATE TABLE dst (a INT) AS SELECT * FROM nonexistent_source")
    assert excinfo.value.errno == 2003


def test_identifier_fully_qualified_without_active_db(_fakesnow: None) -> None:
    with snowflake.connector.connect(database="db1", schema="schema1") as conn, conn.cursor() as cur:
        cur.execute("CREATE TABLE t1 (id INT)")
        cur.execute("INSERT INTO t1 VALUES (42)")

    with snowflake.connector.connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT id FROM IDENTIFIER('db1.schema1.t1')")
        assert cur.fetchall() == [(42,)]


def test_binary_length_parameter(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("CREATE TABLE t_bin (a BINARY(18), b VARBINARY(16))")
    cur.execute("INSERT INTO t_bin VALUES (X'68656C6C6F', X'00010203')")
    cur.execute("SELECT a, b FROM t_bin")
    assert cur.fetchall() == [(b"hello", b"\x00\x01\x02\x03")]


def test_cast_binary_length_parameter(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("SELECT CAST(X'68656C6C6F' AS BINARY(18)), CAST(X'00010203' AS VARBINARY(16))")
    assert cur.fetchall() == [(b"hello", b"\x00\x01\x02\x03")]


@pytest.mark.parametrize(
    "col_def",
    [
        "ts timestamp_ntz(0) default timestamp '2024-01-01 00:00:05.9'",
        "ts timestamp_ntz(0) default cast('2024-01-01 00:00:05.9' as timestamp_ntz(0))",
        "ts timestamp_ntz(0) default (cast('2024-01-01 00:00:05.9' as timestamp_ntz(0)))",
        "d date default dateadd('day', 1, date '2024-01-01')",
        "tm time(3) default time '01:02:03.999999'",
        "ts timestamp_ntz default current_timestamp()",
    ],
)
def test_alter_add_column_rejects_non_literal_default(
    cur: snowflake.connector.cursor.SnowflakeCursor, col_def: str
) -> None:
    cur.execute("create table t_def_alt (id int)")
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc:
        cur.execute(f"alter table t_def_alt add column {col_def}")
    assert exc.value.errno == 2263
    assert exc.value.sqlstate == "22000"


def test_alter_add_column_dollar_quoted_default(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_def_raw (id int)")
    cur.execute("alter table t_def_raw add column s varchar default $$pending$$")
    cur.execute("insert into t_def_raw (id) values (1)")
    assert cur.execute("select id, s from t_def_raw").fetchall() == [(1, "pending")]


def test_alter_add_multiple_columns_rejects_invalid_default_atomically(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute("create table t_alt_atom (id int)")
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc:
        cur.execute("alter table t_alt_atom add column a int, ts timestamp_ntz default current_timestamp()")
    assert exc.value.errno == 2263
    assert [r[0] for r in cur.execute("describe table t_alt_atom").fetchall()] == ["ID"]


def test_typed_ctas_qualified_star_validates_width(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_ctas_qstar_src (a int, b int)")
    cur.execute("insert into t_ctas_qstar_src values (1, 2)")
    cur.execute("create table t_ctas_qstar_ok (x int, y int) as select s.* from t_ctas_qstar_src s")
    assert cur.execute("select x, y from t_ctas_qstar_ok").fetchall() == [(1, 2)]
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc_info:
        cur.execute("create table t_ctas_qstar_bad (a int) as select s.* from t_ctas_qstar_src s")
    assert exc_info.value.errno == 2026


def test_typed_ctas_union_qualified_star_validates_width(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_u_src (a int, b int)")
    cur.execute("insert into t_u_src values (2, 20), (1, 10)")
    cur.execute(
        "create table t_u_ok (x varchar, y varchar) as "
        "(select s.* from t_u_src s union all select s.* from t_u_src s) order by 1 limit 1"
    )
    assert cur.execute("select x, y from t_u_ok").fetchall() == [("1", "10")]

    for query in (
        "create table t_u_bad (x int) as select s.* from t_u_src s union all select s.* from t_u_src s",
        "create table t_u_bad (x int) as (select s.* from t_u_src s union all select s.* from t_u_src s)",
    ):
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc:
            cur.execute(query)
        assert exc.value.errno == 2026


def test_ctas_untyped_column_list(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_untyped_u (x) as select 1 union all select 2")
    assert cur.execute("select x from t_untyped_u order by x").fetchall() == [(1,), (2,)]


def test_typed_ctas_union_by_name_validates_width(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_ubn_ok (x int, y int) as select 1 as a union all by name select 2 as b")
    assert cur.execute("select x, y from t_ubn_ok order by x nulls last").fetchall() == [(1, None), (None, 2)]

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc:
        cur.execute("create table t_ubn_bad (x int) as select 1 as a union all by name select 2 as b")
    assert exc.value.errno == 2026


def test_join_on_rhs_prefers_source_column(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    assert cur.execute("select 0 as k from (select 1 as k) l join (select 1 as key) r on r.key = k").fetchall() == [
        (0,)
    ]


def test_join_on_unary_not_alias_parenthesized(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    assert cur.execute(
        "select not l.a as f from (select true as a union all select null) l join (select 1 as x) r on f is null"
    ).fetchall() == [(None,)]


def test_left_right_substring_number_column_args(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table t (s varchar, n number(38, 0))")
    cur.execute("insert into t values ('abcdef', 2)")
    cur.execute("select left(s, n), right(s, n), substring(s, n, n), substr(s, n) from t")
    assert cur.fetchall() == [("ab", "ef", "bc", "bcdef")]


def test_left_right_substring_round_fractional_args(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute(
        "select left('abcdef', 2.5), left('abcdef', 2.5::float), right('abcdef', 2.4), substring('abcdef', 2.5, 2.5)"
    )
    assert cur.fetchall() == [("abc", "abc", "ef", "cde")]


def test_bitwise_functions_number_columns(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table t (a number(38, 0), b number(38, 0))")
    cur.execute("insert into t values (5, 3)")
    cur.execute("select bitand(a, b), bitor(a, b), bitxor(a, b), bitnot(a) from t")
    assert cur.fetchall() == [(1, 7, 6, -6)]


def test_bitand_rounds_fractional_arg(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select bitand(5.5, 3)")
    assert cur.fetchall() == [(2,)]


def test_bitnot_binary(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select bitnot(x'F0'::binary)")
    assert cur.fetchall() == [(b"\x0f",)]


def test_like_non_text_columns(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table t (n number(38, 0), b boolean, d date)")
    cur.execute("insert into t values (12, true, '2020-01-01')")
    cur.execute("select n like '1%', n ilike '%2', b like 'tr%', d like '2020%', '12' like n from t")
    assert cur.fetchall() == [(True, True, True, True, True)]


def test_like_escape_non_text(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select 12 like '^1%' escape '^', 12 ilike '^1%' escape '^'")
    assert cur.fetchall() == [(True, True)]


def test_like_any_all_non_text(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select 12 like any ('3%', '1%'), 12 like all ('1%', '%2')")
    assert cur.fetchall() == [(True, True)]
