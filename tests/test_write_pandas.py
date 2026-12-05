from __future__ import annotations

import datetime
import json
from typing import Any

import pandas as pd
import pyarrow as pa
import pytest
import pytz
import snowflake.connector
import snowflake.connector.cursor
import snowflake.connector.pandas_tools
from packaging.version import Version

import fakesnow.cursor
import fakesnow.pandas_tools
from tests.utils import indent

CONNECTOR_4 = Version(snowflake.connector.__version__).major < 5
CONNECTOR_CHECKS_UNQUOTED_COLUMNS = Version(snowflake.connector.__version__) >= Version("4.8.1")


def test_write_pandas_auto_create(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        df = pd.DataFrame.from_records(
            [
                {"ID": 1, "FIRST_NAME": "Jenny"},
                {"ID": 2, "FIRST_NAME": "Jasper"},
            ]
        )
        snowflake.connector.pandas_tools.write_pandas(conn, df, "CUSTOMERS", auto_create_table=True)

        cur.execute("select id, first_name from customers")

        assert cur.fetchall() == [(1, "Jenny"), (2, "Jasper")]


@pytest.mark.parametrize("use_logical_type", [None, False, True])
def test_write_pandas_auto_create_dtypes(conn: snowflake.connector.SnowflakeConnection, use_logical_type: bool | None):
    with conn.cursor() as cur:
        df = pd.DataFrame(
            {
                "INT32": pd.Series([1], dtype="int32"),
                "NULLABLE_INT64": pd.Series([1], dtype="Int64"),
                "UINT8": pd.Series([1], dtype="uint8"),
                "FLOAT32": pd.Series([1.5], dtype="float32"),
                "FLOAT64": pd.Series([1.5], dtype="float64"),
                "BOOL": pd.Series([True], dtype="bool"),
                "NULLABLE_BOOL": pd.Series([True], dtype="boolean"),
                "CATEGORY": pd.Series(["a"], dtype="category"),
                "CATEGORY_INT": pd.Series([1], dtype="category"),
                "CATEGORY_FLOAT": pd.Series([1.5], dtype="category"),
                "STRING": pd.Series(["a"], dtype="string"),
                "OBJECT": pd.Series(["a"], dtype="object"),
            }
        )
        snowflake.connector.pandas_tools.write_pandas(
            conn, df, "EXAMPLE", auto_create_table=True, use_logical_type=use_logical_type
        )

        cur.execute("describe table example")

        assert [(r[0], r[1]) for r in cur.fetchall()] == [
            ("INT32", "NUMBER(38,0)"),
            ("NULLABLE_INT64", "NUMBER(38,0)"),
            ("UINT8", "NUMBER(38,0)"),
            ("FLOAT32", "FLOAT"),
            ("FLOAT64", "FLOAT"),
            ("BOOL", "BOOLEAN"),
            ("NULLABLE_BOOL", "BOOLEAN"),
            ("CATEGORY", "VARCHAR(16777216)"),
            ("CATEGORY_INT", "NUMBER(38,0)"),
            ("CATEGORY_FLOAT", "FLOAT"),
            ("STRING", "VARCHAR(16777216)"),
            ("OBJECT", "VARCHAR(16777216)"),
        ]

        cur.execute("select * from example")
        assert cur.fetchall() == [(1, 1, 1, 1.5, 1.5, True, True, "a", 1, 1.5, "a", "a")]


def test_write_pandas_float16_null(conn: snowflake.connector.SnowflakeConnection):
    df = pd.DataFrame({"C": pd.Series([1.5, None], dtype="float16")})
    snowflake.connector.pandas_tools.write_pandas(conn, df, "EXAMPLE", auto_create_table=True)

    with conn.cursor() as cur:
        cur.execute("describe table example")
        assert [(r[0], r[1]) for r in cur.fetchall()] == [("C", "BINARY(8388608)")]

        cur.execute("select * from example")
        assert cur.fetchall() == [(b"\x00>",), (None,)]


def test_write_pandas_auto_create_timestamps(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        at = pd.Timestamp("2025-01-01 12:00")
        df = pd.DataFrame(
            {
                # the precision of the staged column doesn't change what snowflake reads
                "NS": pd.Series([at]).astype("datetime64[ns]"),
                "US": pd.Series([at]).astype("datetime64[us]"),
                "S": pd.Series([at]).astype("datetime64[s]"),
            }
        )
        snowflake.connector.pandas_tools.write_pandas(
            conn, df, "EXAMPLE", auto_create_table=True, use_logical_type=True
        )

        cur.execute("describe table example")
        assert [(r[0], r[1]) for r in cur.fetchall()] == [
            ("NS", "TIMESTAMP_NTZ(9)"),
            ("US", "TIMESTAMP_NTZ(9)"),
            ("S", "TIMESTAMP_NTZ(9)"),
        ]

        cur.execute("select * from example")
        naive = datetime.datetime(2025, 1, 1, 12, 0)
        assert cur.fetchall() == [(naive, naive, naive)]


def test_write_pandas_auto_create_timestamp_tz(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        at = pd.Timestamp("2025-01-01 12:00", tz="UTC")
        df = pd.DataFrame({"TZ": pd.Series([at]).astype("datetime64[us, UTC]")})
        snowflake.connector.pandas_tools.write_pandas(
            conn, df, "EXAMPLE", auto_create_table=True, use_logical_type=True
        )

        cur.execute("select tz from example")
        assert cur.fetchall() == [(datetime.datetime(2025, 1, 1, 12, 0, tzinfo=pytz.utc),)]


@pytest.mark.xfail(reason="a timestamp_ltz column is described as timestamp_tz")
def test_write_pandas_auto_create_timestamp_tz_described_as_ltz(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        df = pd.DataFrame({"TZ": pd.Series([pd.Timestamp("2025-01-01 12:00", tz="UTC")])})
        snowflake.connector.pandas_tools.write_pandas(
            conn, df, "EXAMPLE", auto_create_table=True, use_logical_type=True
        )

        cur.execute("describe table example")
        assert [(r[0], r[1]) for r in cur.fetchall()] == [("TZ", "TIMESTAMP_LTZ(9)")]


def test_write_pandas_auto_create_time(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        at = datetime.time(12, 0)
        df = pd.DataFrame(
            {
                "US": pd.Series([at], dtype=pd.ArrowDtype(pa.time64("us"))),
                "NS": pd.Series([at], dtype=pd.ArrowDtype(pa.time64("ns"))),
            }
        )
        snowflake.connector.pandas_tools.write_pandas(
            conn, df, "EXAMPLE", auto_create_table=True, use_logical_type=True
        )

        cur.execute("describe table example")
        assert [(r[0], r[1]) for r in cur.fetchall()] == [("US", "TIME(9)"), ("NS", "TIME(9)")]

        cur.execute("select * from example")
        assert cur.fetchall() == [(at, at)]


def test_write_pandas_auto_create_category_of_timestamps(conn: snowflake.connector.SnowflakeConnection):
    # parquet stages a category as its category dtype, so USE_LOGICAL_TYPE decides this column too
    with conn.cursor() as cur:
        df = pd.DataFrame(
            {"TS": pd.Series([pd.Timestamp("2025-01-01 12:00")], dtype="datetime64[us]").astype("category")}
        )
        snowflake.connector.pandas_tools.write_pandas(
            conn, df, "EXAMPLE", auto_create_table=True, use_logical_type=True
        )

        cur.execute("describe table example")
        assert [(r[0], r[1]) for r in cur.fetchall()] == [("TS", "TIMESTAMP_NTZ(9)")]

        cur.execute("select * from example")
        assert cur.fetchall() == [(datetime.datetime(2025, 1, 1, 12, 0),)]


def test_write_pandas_auto_create_unsupported_dtype(conn: snowflake.connector.SnowflakeConnection):
    df = pd.DataFrame({"C": pd.Series([pd.Period("2025-01", freq="M")])})

    with pytest.raises(NotImplementedError, match="sql_type dtype=period"):
        snowflake.connector.pandas_tools.write_pandas(conn, df, "EXAMPLE", auto_create_table=True)


def test_write_pandas_quoted_column_names(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor(snowflake.connector.cursor.DictCursor) as dcur:
        # colunmn names with spaces
        dcur.execute('create table customers (id int, "first name" varchar)')
        df = pd.DataFrame.from_records(
            [
                {"ID": 1, "first name": "Jenny"},
                {"ID": 2, "first name": "Jasper"},
            ]
        )
        snowflake.connector.pandas_tools.write_pandas(conn, df, "CUSTOMERS")

        dcur.execute("select * from customers")

        assert dcur.fetchall() == [
            {"ID": 1, "first name": "Jenny"},
            {"ID": 2, "first name": "Jasper"},
        ]


def test_write_pandas_array(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute("create table customers (ID int, FIRST_NAME varchar, LAST_NAME varchar, ORDERS array)")

        df = pd.DataFrame.from_records(
            [
                {"ID": 1, "FIRST_NAME": "Jenny", "LAST_NAME": "P", "ORDERS": ["A", "B"]},
                {"ID": 2, "FIRST_NAME": "Jasper", "LAST_NAME": "M", "ORDERS": ["C", "D"]},
            ]
        )
        snowflake.connector.pandas_tools.write_pandas(conn, df, "CUSTOMERS")

        cur.execute("select * from customers")

        assert indent(cur.fetchall()) == [
            (1, "Jenny", "P", '[\n  "A",\n  "B"\n]'),
            (2, "Jasper", "M", '[\n  "C",\n  "D"\n]'),
        ]


def test_write_pandas_timestamp_ntz(conn: snowflake.connector.SnowflakeConnection):
    # compensate for https://github.com/duckdb/duckdb/issues/7980
    with conn.cursor() as cur:
        cur.execute("create table example (UPDATE_AT_NTZ timestamp_ntz(9))")
        # cur.execute("create table example (UPDATE_AT_NTZ timestamp)")

        now_utc = datetime.datetime.now(pytz.utc)
        df = pd.DataFrame([(now_utc,)], columns=["UPDATE_AT_NTZ"])
        snowflake.connector.pandas_tools.write_pandas(conn, df, "EXAMPLE")

        cur.execute("select * from example")

        assert cur.fetchall() == [(now_utc.replace(tzinfo=None),)]


def test_write_pandas_partial_columns(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute("create table customers (ID int, FIRST_NAME varchar, LAST_NAME varchar)")

        df = pd.DataFrame.from_records(
            [
                {"ID": 1, "FIRST_NAME": "Jenny"},
                {"ID": 2, "FIRST_NAME": "Jasper"},
            ]
        )
        snowflake.connector.pandas_tools.write_pandas(conn, df, "CUSTOMERS")

        cur.execute("select id, first_name, last_name from customers")

        # columns not in dataframe will receive their default value
        assert cur.fetchall() == [(1, "Jenny", None), (2, "Jasper", None)]


def test_write_pandas_dict_as_varchar(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute("create or replace table example (vc varchar, o object)")

        df = pd.DataFrame([({"kind": "vc", "count": 1}, {"kind": "obj", "amount": 2})], columns=["VC", "O"])
        snowflake.connector.pandas_tools.write_pandas(conn, df, "EXAMPLE")

        cur.execute("select * from example")

        # returned values are valid json strings
        # NB: snowflake orders object keys alphabetically, we don't
        r = cur.fetchall()
        assert [(sort_keys(r[0][0], indent=None), sort_keys(r[0][1], indent=2))] == [
            ('{"count":1,"kind":"vc"}', '{\n  "amount": 2,\n  "kind": "obj"\n}')
        ]


def test_write_pandas_dict_different_keys(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute("create or replace table customers (notes variant)")

        df = pd.DataFrame.from_records(
            [
                # rows have dicts with unique keys and values
                {"NOTES": {"k": "v1"}},
                # test single and double quoting
                {"NOTES": {"k2": ["v'2", 'v"3']}},
            ]
        )
        snowflake.connector.pandas_tools.write_pandas(conn, df, "CUSTOMERS")

        cur.execute("select * from customers")

        assert indent(cur.fetchall()) == [('{\n  "k": "v1"\n}',), ('{\n  "k2": [\n    "v\'2",\n    "v\\"3"\n  ]\n}',)]


def test_write_pandas_db_schema(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute("create database db2")
        cur.execute("create schema db2.schema2")
        cur.execute("create or replace table db2.schema2.customers (ID int, FIRST_NAME varchar, LAST_NAME varchar)")

        df = pd.DataFrame.from_records(
            [
                {"ID": 1, "FIRST_NAME": "Jenny"},
                {"ID": 2, "FIRST_NAME": "Jasper"},
            ]
        )
        snowflake.connector.pandas_tools.write_pandas(conn, df, "CUSTOMERS", "DB2", "SCHEMA2")

        cur.execute("select id, first_name, last_name from db2.schema2.customers")

        # columns not in dataframe will receive their default value
        assert cur.fetchall() == [(1, "Jenny", None), (2, "Jasper", None)]


def test_write_pandas_overwrite(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute("create table customers (ID int, FIRST_NAME varchar)")

        df = pd.DataFrame.from_records([{"ID": 1, "FIRST_NAME": "Jenny"}])
        snowflake.connector.pandas_tools.write_pandas(conn, df, "CUSTOMERS")

        df2 = pd.DataFrame.from_records([{"ID": 2, "FIRST_NAME": "Jasper"}])
        snowflake.connector.pandas_tools.write_pandas(conn, df2, "CUSTOMERS", overwrite=True)

        cur.execute("select id, first_name from customers")

        # existing rows are replaced, not appended to
        assert cur.fetchall() == [(2, "Jasper")]


def test_write_pandas_overwrite_auto_create(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute("create table customers (ID int, AGE int)")

        df = pd.DataFrame.from_records([{"ID": 1, "AGE": 20}])
        snowflake.connector.pandas_tools.write_pandas(conn, df, "CUSTOMERS", auto_create_table=True)

        df2 = pd.DataFrame.from_records([{"ID": 2, "AGE": 30}])
        snowflake.connector.pandas_tools.write_pandas(conn, df2, "CUSTOMERS", auto_create_table=True, overwrite=True)

        cur.execute("select id, age from customers")

        # the table is dropped and recreated, so only the new rows remain
        assert cur.fetchall() == [(2, 30)]


def test_write_pandas_auto_create_quotes_table_name(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        df = pd.DataFrame({"ID": [1]})
        snowflake.connector.pandas_tools.write_pandas(conn, df, "lower_t", auto_create_table=True)

        cur.execute("select table_name from information_schema.tables where table_schema = 'SCHEMA1'")

        # quote_identifiers defaults to True, so the table name keeps its case
        assert cur.fetchall() == [("lower_t",)]


def test_write_pandas_auto_create_quotes_column_name(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        df = pd.DataFrame({"id": [1]})
        snowflake.connector.pandas_tools.write_pandas(conn, df, "EXAMPLE", auto_create_table=True)

        cur.execute("describe table example")

        assert [row[0] for row in cur.fetchall()] == ["id"]


def test_write_pandas_auto_create_unquoted_table_name(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        df = pd.DataFrame({"ID": [1]})
        snowflake.connector.pandas_tools.write_pandas(
            conn, df, "lower_t", auto_create_table=True, quote_identifiers=False
        )

        cur.execute("select table_name from information_schema.tables where table_schema = 'SCHEMA1'")

        # unquoted names are upper-cased, like any unquoted identifier
        assert cur.fetchall() == [("LOWER_T",)]


def test_write_pandas_auto_create_unquoted_column_name(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        df = pd.DataFrame({"id": [1]})
        snowflake.connector.pandas_tools.write_pandas(
            conn, df, "EXAMPLE", auto_create_table=True, quote_identifiers=False
        )

        cur.execute("describe table example")

        assert [row[0] for row in cur.fetchall()] == ["ID"]


def test_write_pandas_auto_create_column_name_with_double_quote(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        df = pd.DataFrame({'a"b': [1]})
        snowflake.connector.pandas_tools.write_pandas(conn, df, "EXAMPLE", auto_create_table=True)

        cur.execute("select * from example")

        assert cur.description
        assert [d.name for d in cur.description] == ['a"b']
        assert cur.fetchall() == [(1,)]


def test_write_pandas_quoted_table_name(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute('create table "my-table" (ID int)')

        df = pd.DataFrame({"ID": [1]})
        snowflake.connector.pandas_tools.write_pandas(conn, df, "my-table")

        cur.execute('select * from "my-table"')

        assert cur.fetchall() == [(1,)]


@pytest.mark.skipif(CONNECTOR_4, reason="connector 4 adds quotes to a name only where it lacks them")
def test_write_pandas_already_quoted_table_name(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute('create table "my-table" (ID int)')
        cur.execute('create table """my-table""" (ID int)')

        df = pd.DataFrame({"ID": [1]})
        # quotes the caller adds are part of the name, as the connector escapes them
        snowflake.connector.pandas_tools.write_pandas(conn, df, '"my-table"')

        cur.execute('select * from """my-table"""')
        assert cur.fetchall() == [(1,)]
        cur.execute('select * from "my-table"')
        assert cur.fetchall() == []


@pytest.mark.skipif(not CONNECTOR_4, reason="connector 5 takes the quotes as part of the name")
def test_write_pandas_already_quoted_table_name_connector_4(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute('create table "my-table" (ID int)')

        df = pd.DataFrame({"ID": [1]})
        # connector 4 keeps quotes the caller adds as the name's quoting
        snowflake.connector.pandas_tools.write_pandas(conn, df, '"my-table"')

        cur.execute('select * from "my-table"')
        assert cur.fetchall() == [(1,)]


@pytest.mark.skipif(not CONNECTOR_4, reason="connector 5 doubles a quote inside a name")
def test_write_pandas_table_name_with_double_quote_connector_4(conn: snowflake.connector.SnowflakeConnection):
    df = pd.DataFrame({"ID": [1]})
    # connector 4 quotes a"b as "a"b", which isn't a valid name
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        snowflake.connector.pandas_tools.write_pandas(conn, df, 'a"b')
    assert excinfo.value.errno == 1003


@pytest.mark.skipif(CONNECTOR_4, reason="connector 4 doesn't double a quote inside a name")
def test_write_pandas_table_name_with_double_quote(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        df = pd.DataFrame({"ID": [1]})
        snowflake.connector.pandas_tools.write_pandas(conn, df, 'a"b', auto_create_table=True)

        cur.execute('select * from "a""b"')

        assert cur.fetchall() == [(1,)]


def test_write_pandas_quoted_schema_name(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute('create schema "my-schema"')
        cur.execute('create table "my-schema".customers (ID int)')

        df = pd.DataFrame({"ID": [1]})
        snowflake.connector.pandas_tools.write_pandas(conn, df, "CUSTOMERS", schema="my-schema")

        cur.execute('select * from "my-schema".customers')

        assert cur.fetchall() == [(1,)]


def test_write_pandas_quoted_column_name_lands_in_quoted_column(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute('create table example ("id" int)')

        df = pd.DataFrame({"id": [1]})
        snowflake.connector.pandas_tools.write_pandas(conn, df, "EXAMPLE")

        cur.execute('select "id" from example')

        assert cur.fetchall() == [(1,)]


def test_write_pandas_unquoted_column_name_lands_in_upper_case_column(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute("create table example (id int)")

        df = pd.DataFrame({"id": [1]})
        snowflake.connector.pandas_tools.write_pandas(conn, df, "example", quote_identifiers=False)

        cur.execute('select "ID" from example')

        assert cur.fetchall() == [(1,)]


@pytest.mark.parametrize(
    ("name", "quoted", "error"),
    [
        ("my-table", '"my-table"', "syntax error line 1 at position 2 unexpected '-'."),
        ("my table", '"my table"', "syntax error line 1 at position 3 unexpected 'table'."),
        ('my"table', '"my""table"', "parse error line 1 at position 8 near '<EOF>'."),
    ],
)
def test_write_pandas_unquoted_table_name_must_be_valid(
    conn: snowflake.connector.SnowflakeConnection, name: str, quoted: str, error: str
):
    with conn.cursor() as cur:
        cur.execute(f"create table {quoted} (ID int)")

        df = pd.DataFrame({"ID": [1]})
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            snowflake.connector.pandas_tools.write_pandas(conn, df, name, quote_identifiers=False)
        assert (excinfo.value.errno, excinfo.value.sqlstate) == (1003, "42000")
        assert error in str(excinfo.value)

        cur.execute(f"select * from {quoted}")
        assert cur.fetchall() == []


@pytest.mark.parametrize(
    ("name", "quote_identifiers", "quoted"),
    [
        ("group", False, '"GROUP"'),
        ("qualify", False, '"QUALIFY"'),
        ("select", False, '"SELECT"'),
        ("group", True, '"group"'),
        ("qualify", True, '"qualify"'),
        ("select", True, '"select"'),
    ],
)
def test_write_pandas_table_name_reserved_by_snowflake(
    conn: snowflake.connector.SnowflakeConnection, name: str, quote_identifiers: bool, quoted: str
):
    with conn.cursor() as cur:
        cur.execute(f"create table {quoted} (ID int)")

        df = pd.DataFrame({"ID": [1]})
        # the connector binds the name to IDENTIFIER(?), which takes a word Snowflake reserves in SQL
        snowflake.connector.pandas_tools.write_pandas(conn, df, name, quote_identifiers=quote_identifiers)

        cur.execute(f"select * from {quoted}")
        assert cur.fetchall() == [(1,)]


@pytest.mark.parametrize(
    ("name", "error"),
    [
        ("table(1)", "syntax error line 1 at position 5 unexpected '('."),
        ("example at(offset => -60)", "syntax error line 1 at position 8 unexpected 'at'."),
        ("example.", "syntax error line 1 at position 8 unexpected '<EOF>'."),
        ('a"b"', "syntax error line 1 at position 1 unexpected '\"b\"'."),
        ('"', "syntax error line 1 at position 0 unexpected '\"'."),
        ("123abc", "syntax error line 1 at position 0 unexpected '123'."),
        ("example /* unterminated", "parse error line 1 at position 23 near '<EOF>'."),
        ("example --c\nx", "syntax error line 2 at position 0 unexpected 'x'."),
        ('identifier("example")', "syntax error line 1 at position 11 unexpected '\"example\"'."),
        # Snowflake's whitespace is space, tab, newline and carriage return, and it names a character it doesn't
        # take with the one after it
        ("\vexample", "syntax error line 1 at position 0 unexpected '\x0be'."),
        ("\xa0example", "syntax error line 1 at position 0 unexpected '\xa0e'."),
        ("example\u2003", "syntax error line 1 at position 7 unexpected '\u2003'."),
        ("éxample", "syntax error line 1 at position 0 unexpected 'éx'."),
        ("_", "syntax error line 1 at position 0 unexpected '_'."),
        # a block comment doesn't nest
        ("/* a /* b */ example */", "syntax error line 1 at position 21 unexpected '*'."),
        pytest.param(
            "identifier('example') x",
            "syntax error line 1 at position 22 unexpected 'x'.",
            marks=pytest.mark.skipif(CONNECTOR_4, reason="connector 4 quotes a name containing a single quote"),
        ),
    ],
)
def test_write_pandas_table_name_must_be_a_name(conn: snowflake.connector.SnowflakeConnection, name: str, error: str):
    with conn.cursor() as cur:
        cur.execute("create table example (ID int)")

        df = pd.DataFrame({"ID": [1]})
        # the connector binds the name to IDENTIFIER(?), so it can't be a table expression
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            snowflake.connector.pandas_tools.write_pandas(conn, df, name, quote_identifiers=False)
        assert (excinfo.value.errno, excinfo.value.sqlstate) == (1003, "42000")
        assert error in str(excinfo.value)

        cur.execute("select * from example")
        assert cur.fetchall() == []


@pytest.mark.parametrize(
    "name",
    [
        "example /*c*/",
        "/*c*/ example",
        "example --c\n",
        "example //c",
        "/* multi\nline */example",
        "\texample\n",
        "schema1 . example",
        "/*a*/ schema1 /*b*/ . /*c*/ example /*d*/",
        "schema1.--c\nexample",
        "example --c\r",
        "example //c\r\n",
        "\rexample\r",
        "/* /* */ example",
    ],
)
def test_write_pandas_table_name_with_comments(conn: snowflake.connector.SnowflakeConnection, name: str):
    with conn.cursor() as cur:
        cur.execute("create table example (ID int)")

        df = pd.DataFrame({"ID": [1]})
        # IDENTIFIER() skips whitespace and comments around the name's parts
        snowflake.connector.pandas_tools.write_pandas(conn, df, name, quote_identifiers=False)

        cur.execute("select * from example")
        assert cur.fetchall() == [(1,)]


@pytest.mark.parametrize("overwrite", [False, True])
@pytest.mark.parametrize("comment", ["--c\r", "//c\r", "--c\r\n", "--c\n"])
def test_write_pandas_line_comment_ends_at_line_break(
    conn: snowflake.connector.SnowflakeConnection, comment: str, overwrite: bool
):
    with conn.cursor() as cur:
        cur.execute("create table schema1 (ID int)")
        cur.execute("create table other (ID int)")

        df = pd.DataFrame({"ID": [1]})
        # the comment ends at the line break, so the name is schema1.other, not the table schema1
        snowflake.connector.pandas_tools.write_pandas(
            conn, df, f"schema1 {comment}.other", quote_identifiers=False, overwrite=overwrite
        )

        cur.execute("select * from other")
        assert cur.fetchall() == [(1,)]
        cur.execute("select * from schema1.schema1")
        assert cur.fetchall() == []


def test_write_pandas_line_comment_runs_past_vertical_tab(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute("create table schema1 (ID int)")
        cur.execute("create table other (ID int)")

        df = pd.DataFrame({"ID": [1]})
        # only a newline or carriage return ends the comment, so the name is the table schema1
        snowflake.connector.pandas_tools.write_pandas(conn, df, "schema1 --c\v.other", quote_identifiers=False)

        cur.execute("select * from schema1.schema1")
        assert cur.fetchall() == [(1,)]
        cur.execute("select * from other")
        assert cur.fetchall() == []


@pytest.mark.parametrize("overwrite", [False, True])
def test_write_pandas_auto_create_table_name_with_comments(
    conn: snowflake.connector.SnowflakeConnection, overwrite: bool
):
    with conn.cursor() as cur:
        df = pd.DataFrame({"ID": [1]})
        snowflake.connector.pandas_tools.write_pandas(
            conn, df, "/*c*/ example --c", quote_identifiers=False, auto_create_table=True, overwrite=overwrite
        )

        cur.execute("select * from example")
        assert cur.fetchall() == [(1,)]


@pytest.mark.parametrize("name", ["", "  ", "/*c*/"])
def test_write_pandas_blank_table_name(conn: snowflake.connector.SnowflakeConnection, name: str):
    df = pd.DataFrame({"ID": [1]})
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        snowflake.connector.pandas_tools.write_pandas(conn, df, name, quote_identifiers=False)
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (904, "42000")
    assert f"error line 0 at position -1\ninvalid identifier '{name}'" in str(excinfo.value)


@pytest.mark.parametrize(
    ("quote_identifiers", "shown"), [(False, "DB1.SCHEMA1.EXAMPLE.X"), (True, '"db1.schema1.example.x"')]
)
def test_write_pandas_table_name_with_four_parts(
    conn: snowflake.connector.SnowflakeConnection, quote_identifiers: bool, shown: str
):
    with conn.cursor() as cur:
        cur.execute("create table example (ID int)")

        df = pd.DataFrame({"ID": [1]})
        # unquoted, the name has a part too many; quoted, the connector makes it one name, of a missing table
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            snowflake.connector.pandas_tools.write_pandas(
                conn, df, "db1.schema1.example.x", quote_identifiers=quote_identifiers
            )
        assert (excinfo.value.errno, excinfo.value.sqlstate) == (1757, "42601")
        assert f"Table '{shown}' does not exist" in str(excinfo.value)

        cur.execute("select * from example")
        assert cur.fetchall() == []


@pytest.mark.parametrize(("auto_create_table", "overwrite"), [(True, False), (True, True), (False, True)])
def test_write_pandas_create_or_truncate_table_name_with_four_parts(
    conn: snowflake.connector.SnowflakeConnection, auto_create_table: bool, overwrite: bool
):
    df = pd.DataFrame({"ID": [1]})
    # as Snowflake reports for the connector's CREATE TABLE IF NOT EXISTS or TRUNCATE TABLE
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        snowflake.connector.pandas_tools.write_pandas(
            conn,
            df,
            "db1.schema1.example.x",
            quote_identifiers=False,
            auto_create_table=auto_create_table,
            overwrite=overwrite,
        )
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (2043, "02000")
    assert "Object does not exist, or operation cannot be performed." in str(excinfo.value)


def test_write_pandas_auto_create_quoted_table_name_with_dots(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        df = pd.DataFrame({"ID": [1]})
        # quoted, the four parts are one name
        snowflake.connector.pandas_tools.write_pandas(conn, df, "db1.schema1.example.x", auto_create_table=True)

        cur.execute('select * from "db1.schema1.example.x"')
        assert cur.fetchall() == [(1,)]


@pytest.mark.skipif(CONNECTOR_4, reason="connector 4 quotes a name containing a single quote")
@pytest.mark.parametrize(
    "name",
    [
        "identifier('example')",
        "IDENTIFIER ( 'example' )",
        "/*c*/ identifier(/*c*/ 'example' /*d*/)",
        "identifier('identifier(''example'')')",
    ],
)
def test_write_pandas_identifier_table_name(conn: snowflake.connector.SnowflakeConnection, name: str):
    with conn.cursor() as cur:
        cur.execute("create table example (ID int)")

        df = pd.DataFrame({"ID": [1]})
        # connector 5 binds the name unchanged, and IDENTIFIER() resolves identifier('example') to example
        snowflake.connector.pandas_tools.write_pandas(conn, df, name, quote_identifiers=False)

        cur.execute("select * from example")
        assert cur.fetchall() == [(1,)]


@pytest.mark.parametrize("auto_create_table", [False, True])
def test_write_pandas_dollar_quoted_identifier_table_name(
    conn: snowflake.connector.SnowflakeConnection, auto_create_table: bool
):
    with conn.cursor() as cur:
        if not auto_create_table:
            cur.execute("create table example (ID int)")

        df = pd.DataFrame({"ID": [1]})
        snowflake.connector.pandas_tools.write_pandas(
            conn, df, "identifier($$example$$)", quote_identifiers=False, auto_create_table=auto_create_table
        )

        cur.execute("select * from example")
        assert cur.fetchall() == [(1,)]


@pytest.mark.skipif(CONNECTOR_4, reason="connector 4 quotes a name containing a single quote")
@pytest.mark.xfail(
    raises=NotImplementedError,
    reason="Snowflake decodes escapes in identifier('...'), such as \\x42, which fakesnow doesn't, so it refuses",
    strict=True,
)
@pytest.mark.parametrize(
    ("name", "table"), [("identifier('\"a\\x42b\"')", '"aBb"'), ("identifier('OTH\\ER')", "other")]
)
def test_write_pandas_identifier_table_name_with_escape(
    conn: snowflake.connector.SnowflakeConnection, name: str, table: str
):
    with conn.cursor() as cur:
        cur.execute(f"create table {table} (ID int)")

        df = pd.DataFrame({"ID": [1]})
        snowflake.connector.pandas_tools.write_pandas(conn, df, name, quote_identifiers=False)

        cur.execute(f"select * from {table}")
        assert cur.fetchall() == [(1,)]


@pytest.mark.parametrize("name", ['identifier($$"a\\x42b"$$)', '"a\\x42b"'])
def test_write_pandas_table_name_keeps_backslash(conn: snowflake.connector.SnowflakeConnection, name: str):
    with conn.cursor() as cur:
        cur.execute('create table "a\\x42b" (ID int)')
        cur.execute('create table "aBb" (ID int)')

        df = pd.DataFrame({"ID": [1]})
        # a $$ string and a quoted name keep a backslash as it is
        snowflake.connector.pandas_tools.write_pandas(conn, df, name, quote_identifiers=False)

        cur.execute('select * from "a\\x42b"')
        assert cur.fetchall() == [(1,)]
        cur.execute('select * from "aBb"')
        assert cur.fetchall() == []


@pytest.mark.parametrize(
    ("name", "shown"),
    [
        ("identifier($$my-table$$)", "'$$my-table$$'"),
        pytest.param(
            "identifier('my-table')",
            "''my-table''",
            marks=pytest.mark.skipif(CONNECTOR_4, reason="connector 4 quotes a name containing a single quote"),
        ),
        pytest.param(
            "identifier('')",
            "''''",
            marks=pytest.mark.skipif(CONNECTOR_4, reason="connector 4 quotes a name containing a single quote"),
        ),
    ],
)
def test_write_pandas_identifier_table_name_must_be_valid(
    conn: snowflake.connector.SnowflakeConnection, name: str, shown: str
):
    df = pd.DataFrame({"ID": [1]})
    # the name inside identifier() is checked where its string literal starts
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        snowflake.connector.pandas_tools.write_pandas(conn, df, name, quote_identifiers=False)
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (904, "42000")
    assert f"error line 1 at position 11\ninvalid identifier {shown}" in str(excinfo.value)


@pytest.mark.skipif(not CONNECTOR_4, reason="connector 5 binds the name unchanged")
def test_write_pandas_identifier_table_name_connector_4(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute("create table example (ID int)")

        df = pd.DataFrame({"ID": [1]})
        # connector 4 quotes a name containing a single quote, so this is a table named "identifier('example')"
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            snowflake.connector.pandas_tools.write_pandas(conn, df, "identifier('example')", quote_identifiers=False)
        assert (excinfo.value.errno, excinfo.value.sqlstate) == (1757, "42601")
        assert "Table '\"identifier('example')\"' does not exist" in str(excinfo.value)

        cur.execute("select * from example")
        assert cur.fetchall() == []


@pytest.mark.parametrize(
    ("table_name", "kwargs", "shown"),
    [
        ("missing_t", {}, '"missing_t"'),
        ("missing_t", {"quote_identifiers": False}, "MISSING_T"),
        ("T1", {"schema": "MISSING_S"}, "MISSING_S.T1"),
        pytest.param(
            'a"b',
            {},
            '"a"b"',
            marks=pytest.mark.skipif(CONNECTOR_4, reason="connector 4 doesn't double a quote inside a name"),
        ),
    ],
)
def test_write_pandas_missing_table(
    conn: snowflake.connector.SnowflakeConnection, table_name: str, kwargs: dict[str, Any], shown: str
):
    df = pd.DataFrame({"ID": [1]})
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        snowflake.connector.pandas_tools.write_pandas(conn, df, table_name, **kwargs)
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (1757, "42601")
    # Snowflake doesn't double a quote inside a name it shows
    assert f"Table '{shown}' does not exist" in str(excinfo.value)


@pytest.mark.parametrize(
    ("table_name", "shown"),
    [
        ('""', '""'),
        ('schema1.""', 'SCHEMA1.""'),
        ('"".example', '"".EXAMPLE'),
        ('"".schema1.example', '"".SCHEMA1.EXAMPLE'),
    ],
)
def test_write_pandas_table_name_with_empty_part(
    conn: snowflake.connector.SnowflakeConnection, table_name: str, shown: str
):
    with conn.cursor() as cur:
        cur.execute("create table example (ID int)")

        df = pd.DataFrame({"ID": [1]})
        # an empty quoted part is a name too, of a missing object, so it doesn't fall back to the current schema
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            snowflake.connector.pandas_tools.write_pandas(conn, df, table_name, quote_identifiers=False)
        assert (excinfo.value.errno, excinfo.value.sqlstate) == (1757, "42601")
        assert f"Table '{shown}' does not exist" in str(excinfo.value)

        cur.execute("select * from example")
        assert cur.fetchall() == []


@pytest.mark.parametrize(
    ("table_name", "kwargs", "error"),
    [
        ('"".example', {"auto_create_table": True}, "Schema 'DB1.\"\"' does not exist or not authorized."),
        ('"".example', {"overwrite": True}, "Schema 'DB1.\"\"' does not exist or not authorized."),
        ('"".schema1.example', {"auto_create_table": True}, "Database '\"\"' does not exist or not authorized."),
    ],
)
def test_write_pandas_create_or_truncate_in_empty_schema(
    conn: snowflake.connector.SnowflakeConnection, table_name: str, kwargs: dict[str, Any], error: str
):
    df = pd.DataFrame({"ID": [1]})
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        snowflake.connector.pandas_tools.write_pandas(conn, df, table_name, quote_identifiers=False, **kwargs)
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (2003, "02000")
    assert error in str(excinfo.value)


@pytest.mark.xfail(
    raises=NotImplementedError,
    reason='Snowflake creates a table named "", which DuckDB can\'t name, so fakesnow refuses',
    strict=True,
)
def test_write_pandas_auto_create_empty_table_name(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        df = pd.DataFrame({"ID": [1]})
        snowflake.connector.pandas_tools.write_pandas(conn, df, '""', quote_identifiers=False, auto_create_table=True)

        cur.execute('select * from ""')
        assert cur.fetchall() == [(1,)]


@pytest.mark.skipif(not CONNECTOR_4, reason="connector 5 creates a missing table for overwrite")
def test_write_pandas_overwrite_empty_table_name_connector_4(conn: snowflake.connector.SnowflakeConnection):
    df = pd.DataFrame({"ID": [1]})
    # connector 4 truncates the table, which doesn't exist
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        snowflake.connector.pandas_tools.write_pandas(conn, df, '""', quote_identifiers=False, overwrite=True)
    assert (excinfo.value.errno, excinfo.value.sqlstate) == (2003, "42S02")
    assert "Table 'DB1.SCHEMA1.\"\"' does not exist or not authorized." in str(excinfo.value)


@pytest.mark.skipif(CONNECTOR_4, reason="connector 4 leaves out an empty schema")
@pytest.mark.parametrize(
    ("table_name", "kwargs", "shown"),
    [("EXAMPLE", {"schema": ""}, '"".EXAMPLE'), ("", {}, '""')],
)
def test_write_pandas_empty_name(
    conn: snowflake.connector.SnowflakeConnection, table_name: str, kwargs: dict[str, Any], shown: str
):
    with conn.cursor() as cur:
        cur.execute("create table example (ID int)")

        df = pd.DataFrame({"ID": [1]})
        # connector 5 quotes an empty name as "", which names a missing object
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            snowflake.connector.pandas_tools.write_pandas(conn, df, table_name, **kwargs)
        assert (excinfo.value.errno, excinfo.value.sqlstate) == (1757, "42601")
        assert f"Table '{shown}' does not exist" in str(excinfo.value)

        cur.execute("select * from example")
        assert cur.fetchall() == []


@pytest.mark.skipif(not CONNECTOR_4, reason="connector 5 quotes an empty name as a name")
def test_write_pandas_empty_name_connector_4(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute("create table example (ID int)")

        df = pd.DataFrame({"ID": [1]})
        # connector 4 leaves out an empty schema
        snowflake.connector.pandas_tools.write_pandas(conn, df, "EXAMPLE", schema="")
        cur.execute("select * from example")
        assert cur.fetchall() == [(1,)]

        # and quotes an empty table name as a lone ", which isn't a name
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            snowflake.connector.pandas_tools.write_pandas(conn, df, "")
        assert (excinfo.value.errno, excinfo.value.sqlstate) == (1003, "42000")
        assert "syntax error line 1 at position 0 unexpected '\"'." in str(excinfo.value)


def test_write_pandas_temporary_table(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute("create temporary table example (ID int)")

        df = pd.DataFrame({"ID": [7]})
        snowflake.connector.pandas_tools.write_pandas(conn, df, "EXAMPLE")

        cur.execute("select * from example")
        assert cur.fetchall() == [(7,)]


def test_write_pandas_temporary_table_shadows_permanent(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute("create table example (ID int)")
        cur.execute("create temporary table example (ID int)")

        df = pd.DataFrame({"ID": [7]})
        snowflake.connector.pandas_tools.write_pandas(conn, df, "EXAMPLE")

        cur.execute("select * from example")
        assert cur.fetchall() == [(7,)]
        # dropping the temporary table reveals the permanent one, which is unchanged
        cur.execute("drop table example")
        cur.execute("select * from example")
        assert cur.fetchall() == []


def test_write_pandas_overwrite_auto_create_temporary_table(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute("create temporary table example (ID int, AGE int)")
        cur.execute("insert into example values (1, 20)")

        df = pd.DataFrame({"ID": [7]})
        snowflake.connector.pandas_tools.write_pandas(conn, df, "EXAMPLE", auto_create_table=True, overwrite=True)

        # the temporary table is dropped and replaced with a table of the dataframe's columns
        cur.execute("select * from example")
        assert cur.fetchall() == [(7,)]


def test_write_pandas_overwrite_auto_create_temporary_table_shadowing_permanent(
    conn: snowflake.connector.SnowflakeConnection,
):
    with conn.cursor() as cur:
        cur.execute("create table example (ID int)")
        cur.execute("insert into example values (99)")
        cur.execute("create temporary table example (ID int)")

        df = pd.DataFrame({"ID": [7]})
        # the connector drops the temporary table, then can't rename its new table over the permanent one
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            snowflake.connector.pandas_tools.write_pandas(conn, df, "EXAMPLE", auto_create_table=True, overwrite=True)
        assert (excinfo.value.errno, excinfo.value.sqlstate) == (2002, "42710")

        cur.execute("select * from example")
        assert cur.fetchall() == [(99,)]
        cur.execute("select table_name from information_schema.tables where table_schema = 'SCHEMA1'")
        assert cur.fetchall() == [("EXAMPLE",)]


@pytest.mark.parametrize("current_schema_has_table", [True, False])
@pytest.mark.parametrize(
    ("database", "table_name", "kwargs"),
    [
        ("DB1", "s2.t1", {"quote_identifiers": False}),
        ("DB1", '"S2"."T1"', {"quote_identifiers": False}),
        ("DB1", "T1", {"schema": "S2"}),
        ("DB2", "db2.s2.t1", {"quote_identifiers": False}),
        ("DB2", "T1", {"database": "DB2", "schema": "S2"}),
    ],
)
def test_write_pandas_overwrite_auto_create_in_another_schema(
    conn: snowflake.connector.SnowflakeConnection,
    database: str,
    table_name: str,
    kwargs: dict[str, Any],
    current_schema_has_table: bool,
):
    with conn.cursor() as cur:
        if current_schema_has_table:
            cur.execute("create table schema1.t1 (ID int)")
            cur.execute("insert into schema1.t1 values (1)")
        if database != "DB1":
            cur.execute(f"create database {database}")
        cur.execute(f"create schema {database}.s2")
        cur.execute(f"create table {database}.s2.t1 (ID int)")
        cur.execute(f"insert into {database}.s2.t1 values (99)")
        cur.execute("use schema db1.schema1")

        df = pd.DataFrame({"ID": [42]})
        snowflake.connector.pandas_tools.write_pandas(
            conn, df, table_name, auto_create_table=True, overwrite=True, **kwargs
        )

        cur.execute(f"select * from {database}.s2.t1")
        assert cur.fetchall() == [(42,)]
        # no staging table is left behind
        cur.execute(f"select table_name from {database}.information_schema.tables where table_schema = 'S2'")
        assert cur.fetchall() == [("T1",)]
        cur.execute("select table_name from db1.information_schema.tables where table_schema = 'SCHEMA1'")
        assert cur.fetchall() == ([("T1",)] if current_schema_has_table else [])
        if current_schema_has_table:
            cur.execute("select * from schema1.t1")
            assert cur.fetchall() == [(1,)]


def test_write_pandas_overwrite_auto_create_cleanup_keeps_original_error(
    conn: snowflake.connector.SnowflakeConnection, monkeypatch: pytest.MonkeyPatch
):
    def fail_insert(*args: Any, **kwargs: Any) -> int:
        raise ValueError("insert failed")

    execute = fakesnow.cursor.FakeSnowflakeCursor.execute

    def fail_staging_drop(
        self: fakesnow.cursor.FakeSnowflakeCursor, command: str, *args: Any, **kwargs: Any
    ) -> fakesnow.cursor.FakeSnowflakeCursor:
        if command.startswith("DROP TABLE IF EXISTS") and "__WRITE_PANDAS_TABLE_" in command:
            raise RuntimeError("cleanup failed")
        return execute(self, command, *args, **kwargs)

    monkeypatch.setattr(fakesnow.pandas_tools, "_insert_df", fail_insert)
    monkeypatch.setattr(fakesnow.cursor.FakeSnowflakeCursor, "execute", fail_staging_drop)

    df = pd.DataFrame({"ID": [7]})
    with pytest.raises(ValueError, match="insert failed"):
        snowflake.connector.pandas_tools.write_pandas(conn, df, "EXAMPLE", auto_create_table=True, overwrite=True)


@pytest.mark.parametrize(
    ("target_column", "dataframe_column", "quote_identifiers", "identifier"),
    # Snowflake leaves the quotes off a name that is valid unquoted, as "ID" is
    [
        ("ID", "id", True, '"id"'),
        ("id", "ID", True, "ID"),
        ("id", "id", False, "ID"),
        ("ID", "SELECT", True, "SELECT"),
        # nor does it double a quote inside a name
        ("ID", 'a"b', True, '"a"b"'),
    ],
)
def test_write_pandas_column_case_mismatch(
    conn: snowflake.connector.SnowflakeConnection,
    target_column: str,
    dataframe_column: str,
    quote_identifiers: bool,
    identifier: str,
):
    with conn.cursor() as cur:
        cur.execute(f'create table example ("{target_column}" int)')
        df = pd.DataFrame({dataframe_column: [1]})

        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            snowflake.connector.pandas_tools.write_pandas(conn, df, "EXAMPLE", quote_identifiers=quote_identifiers)

        assert (excinfo.value.errno, excinfo.value.sqlstate) == (904, "42000")
        assert f"invalid identifier '{identifier}'" in str(excinfo.value)


@pytest.mark.skipif(not CONNECTOR_CHECKS_UNQUOTED_COLUMNS, reason="connector 4 checks this from 4.8.1")
def test_write_pandas_unquoted_column_requires_valid_identifier(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute('create table example ("my col" int)')
        df = pd.DataFrame({"my col": [1]})

        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            snowflake.connector.pandas_tools.write_pandas(conn, df, "EXAMPLE", quote_identifiers=False)

        # raised by the connector itself before any SQL is sent
        assert excinfo.value.errno == -1
        assert "'my col'" in str(excinfo.value)


@pytest.mark.skipif(CONNECTOR_4, reason="connector 4 words this check differently")
def test_write_pandas_unquoted_column_requires_valid_identifier_message(conn: snowflake.connector.SnowflakeConnection):
    df = pd.DataFrame({"my col": [1]})

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        snowflake.connector.pandas_tools.write_pandas(conn, df, "EXAMPLE", quote_identifiers=False)

    assert str(excinfo.value) == (
        "------: Column name 'my col' is not a valid unquoted identifier. "
        "Use quote_identifiers=True to allow other names."
    )


def test_write_pandas_unquoted_column_names_reserved_by_duckdb(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        df = pd.DataFrame({"pivot": [1], "semi": [2]})
        snowflake.connector.pandas_tools.write_pandas(
            conn, df, "EXAMPLE", auto_create_table=True, quote_identifiers=False
        )

        cur.execute("select pivot, semi from example")
        assert cur.fetchall() == [(1, 2)]


@pytest.mark.parametrize(
    "name",
    [
        "when",
        "default",
        "join",
        pytest.param(
            "case",
            marks=pytest.mark.xfail(
                reason="fakesnow puts the unquoted column into its own CREATE TABLE, where case can't be parsed",
                strict=True,
            ),
        ),
    ],
)
def test_write_pandas_auto_create_unquoted_column_name_snowflake_accepts(
    conn: snowflake.connector.SnowflakeConnection, name: str
):
    with conn.cursor() as cur:
        df = pd.DataFrame({name: [7]})
        snowflake.connector.pandas_tools.write_pandas(
            conn, df, "EXAMPLE", auto_create_table=True, quote_identifiers=False
        )

        cur.execute(f'select "{name.upper()}" from example')
        assert cur.fetchall() == [(7,)]


@pytest.mark.xfail(
    reason=(
        "write_pandas doesn't check an unquoted column name against the words Snowflake reserves, so it accepts it "
        "or, with auto_create_table, fails with another error. #482's check covers only some of these words, not "
        "select, from, where, values or not, and doesn't run on write_pandas's columns"
    ),
    strict=True,
)
@pytest.mark.parametrize("auto_create_table", [False, True])
@pytest.mark.parametrize("name", ["group", "order", "qualify", "null", "select", "from", "where", "values", "not"])
def test_write_pandas_unquoted_column_name_reserved_by_snowflake(
    conn: snowflake.connector.SnowflakeConnection, name: str, auto_create_table: bool
):
    with conn.cursor() as cur:
        if not auto_create_table:
            cur.execute(f'create table example ("{name.upper()}" int)')

        df = pd.DataFrame({name: [7]})
        # the connector puts the column unquoted into its COPY INTO, or CREATE TABLE, which Snowflake can't parse
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            snowflake.connector.pandas_tools.write_pandas(
                conn, df, "EXAMPLE", quote_identifiers=False, auto_create_table=auto_create_table
            )
        assert (excinfo.value.errno, excinfo.value.sqlstate) == (1003, "42000")
        assert f"unexpected '{name}'." in str(excinfo.value)


def test_write_pandas_overwrite_quoted_table_name(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute('create table "my-table" (ID int)')
        cur.execute('insert into "my-table" values (1)')

        df = pd.DataFrame({"ID": [2]})
        snowflake.connector.pandas_tools.write_pandas(conn, df, "my-table", overwrite=True)

        cur.execute('select * from "my-table"')

        assert cur.fetchall() == [(2,)]


def test_write_pandas_overwrite_auto_create_quoted_table_name(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute('create table "my-table" (ID int, AGE int)')
        cur.execute('insert into "my-table" values (1, 20)')

        df = pd.DataFrame({"ID": [2]})
        snowflake.connector.pandas_tools.write_pandas(conn, df, "my-table", auto_create_table=True, overwrite=True)

        cur.execute('select * from "my-table"')

        # the table is dropped and recreated with the dataframe's columns
        assert cur.fetchall() == [(2,)]


def sort_keys(sdict: str, indent: int | None = 2) -> str:
    return json.dumps(
        json.loads(sdict, object_pairs_hook=lambda x: dict(sorted(x))),
        indent=indent,
        separators=None if indent else (",", ":"),
    )
