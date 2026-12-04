from __future__ import annotations

import datetime
import json
import os
from decimal import Decimal

import duckdb
import pandas as pd
import pyarrow as pa
import pytest
import pytz
import snowflake.connector
import snowflake.connector.cursor
import snowflake.connector.pandas_tools

from tests.utils import indent

CONNECTOR_5 = int(snowflake.connector.__version__.split(".")[0]) >= 5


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


def sort_keys(sdict: str, indent: int | None = 2) -> str:
    return json.dumps(
        json.loads(sdict, object_pairs_hook=lambda x: dict(sorted(x))),
        indent=indent,
        separators=None if indent else (",", ":"),
    )


def _mixed_case_table(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute('create table "Mixed" (ID int)')
    cur.execute('insert into "Mixed" values (99)')


@pytest.mark.parametrize(
    "kwargs",
    [
        {"overwrite": True},
        {"overwrite": True, "auto_create_table": True},
        {"overwrite": True, "database": "DB1", "schema": "SCHEMA1"},
        {"overwrite": True, "auto_create_table": True, "database": "DB1", "schema": "SCHEMA1"},
    ],
)
def test_write_pandas_overwrite_mixed_case_table(conn: snowflake.connector.SnowflakeConnection, kwargs: dict):
    with conn.cursor() as cur:
        _mixed_case_table(cur)

        # the connector quotes the table name, so "Mixed" names the table created as "Mixed"
        snowflake.connector.pandas_tools.write_pandas(conn, pd.DataFrame({"ID": [7]}), "Mixed", **kwargs)

        assert cur.execute('select * from "Mixed"').fetchall() == [(7,)]


def test_write_pandas_auto_create_mixed_case_table(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        snowflake.connector.pandas_tools.write_pandas(conn, pd.DataFrame({"ID": [7]}), "Mixed", auto_create_table=True)

        assert cur.execute('select * from "Mixed"').fetchall() == [(7,)]
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            cur.execute("select * from Mixed")
        assert excinfo.value.errno == 2003


def test_write_pandas_overwrite_temporary_table_shadowing_a_permanent_one(
    conn: snowflake.connector.SnowflakeConnection,
):
    with conn.cursor() as cur:
        _mixed_case_table(cur)
        cur.execute('create temporary table "Mixed" (ID int)')
        cur.execute('insert into "Mixed" values (5)')

        snowflake.connector.pandas_tools.write_pandas(conn, pd.DataFrame({"ID": [7]}), "Mixed", overwrite=True)

        # the temporary table is written, and the permanent one it shadows is left as it was
        assert cur.execute('select * from "Mixed"').fetchall() == [(7,)]
        cur.execute('drop table "Mixed"')
        assert cur.execute('select * from "Mixed"').fetchall() == [(99,)]


# Snowflake creates "Mixed" beside MIXED, but DuckDB matches names regardless of case, so can't hold both
_creates_beside_another_case = pytest.mark.xfail(
    reason='Snowflake creates "Mixed" beside MIXED', raises=NotImplementedError, strict=True
)


@pytest.mark.parametrize(
    "kwargs",
    [
        {},
        pytest.param({"overwrite": True}, marks=_creates_beside_another_case if CONNECTOR_5 else ()),
        pytest.param({"auto_create_table": True}, marks=_creates_beside_another_case),
        pytest.param({"auto_create_table": True, "overwrite": True}, marks=_creates_beside_another_case),
    ],
)
def test_write_pandas_quoted_name_when_only_another_case_exists(
    conn: snowflake.connector.SnowflakeConnection, kwargs: dict
):
    with conn.cursor() as cur:
        cur.execute("create table mixed (ID int)")
        cur.execute("insert into mixed values (99)")
        df = pd.DataFrame({"ID": [7]})

        if not kwargs:
            # the connector copies into "Mixed", which doesn't exist
            with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
                snowflake.connector.pandas_tools.write_pandas(conn, df, "Mixed")
            assert (excinfo.value.errno, excinfo.value.sqlstate) == (1757, "42601")
        elif kwargs == {"overwrite": True} and not CONNECTOR_5:
            # connector 4.8.1 truncates "Mixed", which doesn't exist
            with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
                snowflake.connector.pandas_tools.write_pandas(conn, df, "Mixed", **kwargs)
            assert (excinfo.value.errno, excinfo.value.sqlstate) == (2003, "42S02")
        else:
            # the connector creates "Mixed", as connector 5 does for overwrite too
            snowflake.connector.pandas_tools.write_pandas(conn, df, "Mixed", **kwargs)
            assert cur.execute('select * from "Mixed"').fetchall() == [(7,)]

        assert cur.execute("select * from mixed").fetchall() == [(99,)]


_WRITE_MODES = [
    {},
    {"overwrite": True},
    {"auto_create_table": True},
    {"auto_create_table": True, "overwrite": True},
]


@pytest.mark.parametrize("kwargs", _WRITE_MODES)
def test_write_pandas_without_current_schema(conn: snowflake.connector.SnowflakeConnection, kwargs: dict):
    with conn.cursor() as cur:
        cur.execute("create table t (ID int)")
        cur.execute("insert into t values (99)")
        df = pd.DataFrame({"ID": [7]})

        # USE DATABASE leaves the session without a current schema, where the connector first creates its stage
        cur.execute("use database db1")
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            snowflake.connector.pandas_tools.write_pandas(conn, df, "T", **kwargs)
        assert str(excinfo.value) == (
            "090106 (22000): Cannot perform CREATE TEMPSTAGE. This session does not have a current schema. "
            "Call 'USE SCHEMA', or use a qualified name."
        )

        # as it does when the schema it names doesn't exist
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as missing:
            snowflake.connector.pandas_tools.write_pandas(conn, df, "T", schema="SCHEMA2", **kwargs)
        assert str(missing.value) == str(excinfo.value)

        snowflake.connector.pandas_tools.write_pandas(conn, df, "T", schema="SCHEMA1", **kwargs)

        cur.execute("use schema schema1")
        assert cur.execute("select * from t order by id").fetchall() == (
            [(7,)] if kwargs.get("overwrite") else [(7,), (99,)]
        )


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param(
            {},
            marks=pytest.mark.xfail(
                bool(os.getenv("TEST_SERVER")),
                reason="the server's PUT fails for a stage it creates in a schema that doesn't exist",
                raises=AssertionError,
                strict=True,
            ),
        ),
        *_WRITE_MODES[1:],
    ],
)
@pytest.mark.parametrize(
    ("location", "missing"),
    [
        ({"database": "db1", "schema": "SCHEMA1"}, """Database '"db1"'"""),
        ({"database": "DB1", "schema": "schema1"}, """Schema 'DB1."schema1"'"""),
    ],
)
def test_write_pandas_database_or_schema_in_another_case(
    conn: snowflake.connector.SnowflakeConnection, kwargs: dict, location: dict, missing: str
):
    with conn.cursor() as cur:
        cur.execute("create table t (ID int)")
        cur.execute("insert into t values (99)")

        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            snowflake.connector.pandas_tools.write_pandas(conn, pd.DataFrame({"ID": [7]}), "T", **location, **kwargs)

        if kwargs:
            assert (excinfo.value.errno, excinfo.value.sqlstate) == (2003, "02000")
            assert f"SQL compilation error:\n{missing} does not exist or not authorized." in excinfo.value.msg
        else:
            # the connector copies into a table that doesn't exist
            assert (excinfo.value.errno, excinfo.value.sqlstate) == (1757, "42601")
        # nothing is created, dropped or truncated
        assert cur.execute("select * from t").fetchall() == [(99,)]


# write_pandas handles a location that isn't plainly written, eg: with an empty part, as it did before it followed
# Snowflake's case rules, which writes the table where the rest of the location names
_writes_without_empty_part = pytest.mark.xfail(
    CONNECTOR_5,
    reason="Snowflake doesn't take connector 5's empty part for the current database or schema",
    raises=pytest.fail.Exception,
    strict=True,
)


@_writes_without_empty_part
@pytest.mark.parametrize("kwargs", _WRITE_MODES)
@pytest.mark.parametrize(
    ("location", "missing", "written"),
    [
        ({"schema": ""}, """Schema 'DB1.""'""", '"".T'),
        ({"database": "", "schema": "SCHEMA1"}, """Database '""'""", '"".SCHEMA1.T'),
        ({"database": "", "schema": ""}, """Database '""'""", '""."".T'),
    ],
)
def test_write_pandas_empty_database_or_schema(
    conn: snowflake.connector.SnowflakeConnection, kwargs: dict, location: dict, missing: str, written: str
):
    with conn.cursor() as cur:
        cur.execute("create table t (ID int)")
        cur.execute("insert into t values (99)")
        df = pd.DataFrame({"ID": [7]})

        if not CONNECTOR_5:
            # connector 4.8.1 leaves out an empty database or schema, so writes the table in the current one
            snowflake.connector.pandas_tools.write_pandas(conn, df, "T", **location, **kwargs)
            assert cur.execute("select * from t order by id").fetchall() == (
                [(7,)] if kwargs.get("overwrite") else [(7,), (99,)]
            )
            return

        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            snowflake.connector.pandas_tools.write_pandas(conn, df, "T", **location, **kwargs)

        if kwargs:
            # connector 5 quotes an empty database or schema, which names one that doesn't exist, not the current one
            assert (excinfo.value.errno, excinfo.value.sqlstate) == (2003, "02000")
            assert f"SQL compilation error:\n{missing} does not exist or not authorized." in excinfo.value.msg
        else:
            # the connector copies into a table that doesn't exist
            assert (excinfo.value.errno, excinfo.value.sqlstate) == (1757, "42601")
            assert f"SQL compilation error:\nTable '{written}' does not exist" in excinfo.value.msg
        # nothing is created, dropped or truncated
        assert cur.execute("select * from t").fetchall() == [(99,)]


@pytest.mark.parametrize(
    ("table_name", "written"),
    [
        ("no_such_t", "NO_SUCH_T"),
        ("SCHEMA1.NO_SUCH_T", "SCHEMA1.NO_SUCH_T"),
        ("DB1.SCHEMA1.NO_SUCH_T", "DB1.SCHEMA1.NO_SUCH_T"),
    ],
)
def test_write_pandas_append_to_missing_table(
    conn: snowflake.connector.SnowflakeConnection, table_name: str, written: str
):
    # the connector copies into a table that doesn't exist, which Snowflake names as written
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        snowflake.connector.pandas_tools.write_pandas(
            conn, pd.DataFrame({"ID": [7]}), table_name, quote_identifiers=False
        )
    assert str(excinfo.value) == f"001757 (42601): SQL compilation error:\nTable '{written}' does not exist"


@pytest.mark.xfail(
    reason="Snowflake reads DB..T as DB.PUBLIC.T, where fakesnow fails or writes elsewhere, as before",
    raises=(duckdb.Error, snowflake.connector.errors.ProgrammingError, AssertionError, pytest.fail.Exception),
    strict=True,
)
@pytest.mark.parametrize("kwargs", _WRITE_MODES)
@pytest.mark.parametrize("database", ["DB1", "NO_DB"])
@pytest.mark.parametrize("schema_argument", [False, True], ids=["table_name", "schema_argument"])
def test_write_pandas_unquoted_omitted_schema(
    conn: snowflake.connector.SnowflakeConnection, kwargs: dict, database: str, schema_argument: bool
):
    with conn.cursor() as cur:
        # every Snowflake database has a PUBLIC schema
        cur.execute("create schema if not exists db1.public")
        cur.execute("use schema db1.schema1")
        cur.execute("create table t (ID int)")
        cur.execute("insert into t values (99)")
        df = pd.DataFrame({"ID": [7]})
        # DB..T, which connector 5 writes for an empty schema too, names DB.PUBLIC.T
        location = (
            {"table_name": "T", "database": database, "schema": ""}
            if schema_argument
            else {"table_name": f"{database}..T"}
        )

        if schema_argument and not CONNECTOR_5:
            # connector 4.8.1 leaves out an empty schema, so DB.T names the schema DB in the current database
            with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
                snowflake.connector.pandas_tools.write_pandas(conn, df, quote_identifiers=False, **location, **kwargs)
            if kwargs:
                assert (excinfo.value.errno, excinfo.value.sqlstate) == (2003, "02000")
                assert f"SQL compilation error:\nSchema 'DB1.{database}' does not exist" in excinfo.value.msg
            else:
                assert (excinfo.value.errno, excinfo.value.sqlstate) == (1757, "42601")
                assert f"SQL compilation error:\nTable '{database}.T' does not exist" in excinfo.value.msg
        elif database == "DB1" and (kwargs.get("auto_create_table") or (kwargs and CONNECTOR_5)):
            # the connector creates DB1.PUBLIC.T
            snowflake.connector.pandas_tools.write_pandas(conn, df, quote_identifiers=False, **location, **kwargs)
            assert cur.execute("select * from db1.public.t").fetchall() == [(7,)]
        else:
            with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
                snowflake.connector.pandas_tools.write_pandas(conn, df, quote_identifiers=False, **location, **kwargs)
            if not kwargs:
                # the connector copies into a table that doesn't exist
                assert (excinfo.value.errno, excinfo.value.sqlstate) == (1757, "42601")
                assert f"SQL compilation error:\nTable '{database}.PUBLIC.T' does not exist" in excinfo.value.msg
            elif database == "DB1":
                # connector 4.8.1 truncates a table that doesn't exist
                assert (excinfo.value.errno, excinfo.value.sqlstate) == (2003, "42S02")
            else:
                assert (excinfo.value.errno, excinfo.value.sqlstate) == (2003, "02000")
                assert "SQL compilation error:\nDatabase 'NO_DB' does not exist" in excinfo.value.msg
        assert cur.execute("select * from t").fetchall() == [(99,)]


@_writes_without_empty_part
@pytest.mark.parametrize("kwargs", _WRITE_MODES)
@pytest.mark.parametrize(
    "location", [{"schema": ""}, {"database": "", "schema": "SCHEMA1"}, {"database": "", "schema": ""}]
)
def test_write_pandas_unquoted_empty_database_or_schema(
    conn: snowflake.connector.SnowflakeConnection, kwargs: dict, location: dict
):
    with conn.cursor() as cur:
        cur.execute("create table t (ID int)")
        cur.execute("insert into t values (99)")
        df = pd.DataFrame({"ID": [7]})

        if not CONNECTOR_5:
            # connector 4.8.1 leaves out an empty database or schema, so writes the table in the current one
            snowflake.connector.pandas_tools.write_pandas(conn, df, "T", quote_identifiers=False, **location, **kwargs)
            assert cur.execute("select * from t order by id").fetchall() == (
                [(7,)] if kwargs.get("overwrite") else [(7,), (99,)]
            )
            return

        # connector 5 writes the empty part unquoted, so the name starts with a dot
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            snowflake.connector.pandas_tools.write_pandas(conn, df, "T", quote_identifiers=False, **location, **kwargs)
        assert str(excinfo.value) == (
            "001003 (42000): SQL compilation error:\nsyntax error line 1 at position 0 unexpected '.'."
        )
        # nothing is created, dropped or truncated
        assert cur.execute("select * from t").fetchall() == [(99,)]


@pytest.mark.parametrize("kwargs", _WRITE_MODES)
@pytest.mark.parametrize("table_name", ["SCHEMA1.T", "DB1.SCHEMA1.T"])
def test_write_pandas_qualified_table_name_without_current_schema(
    conn: snowflake.connector.SnowflakeConnection, kwargs: dict, table_name: str
):
    with conn.cursor() as cur:
        cur.execute("create table t (ID int)")
        cur.execute("insert into t values (99)")

        # the connector creates its stage where database and schema name, not where the table name does
        cur.execute("use database db1")
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            snowflake.connector.pandas_tools.write_pandas(
                conn, pd.DataFrame({"ID": [7]}), table_name, quote_identifiers=False, **kwargs
            )
        assert str(excinfo.value) == (
            "090106 (22000): Cannot perform CREATE TEMPSTAGE. This session does not have a current schema. "
            "Call 'USE SCHEMA', or use a qualified name."
        )

        cur.execute("use schema schema1")
        assert cur.execute("select * from t").fetchall() == [(99,)]


@pytest.mark.parametrize("kwargs", _WRITE_MODES)
def test_write_pandas_database_without_schema(conn: snowflake.connector.SnowflakeConnection, kwargs: dict):
    with conn.cursor() as cur:
        cur.execute("create table t (ID int)")
        cur.execute("insert into t values (99)")

        # the connector refuses a database without a schema before anything else
        msg = (
            "schema must be provided when database is specified"
            if CONNECTOR_5
            else "Schema has to be provided to write_pandas when a database is provided"
        )
        with pytest.raises(snowflake.connector.errors.ProgrammingError, match=msg) as excinfo:
            snowflake.connector.pandas_tools.write_pandas(
                conn, pd.DataFrame({"ID": [7]}), "T", database="DB1", **kwargs
            )
        assert excinfo.value.errno == -1

        assert cur.execute("select * from t").fetchall() == [(99,)]


@pytest.mark.parametrize("quote_identifiers", [True, False])
@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param(
            {},
            marks=pytest.mark.xfail(
                reason="Snowflake fails with a ProgrammingError, where DuckDB's parser error leaks, as before",
                raises=duckdb.ParserException,
                strict=True,
            ),
        ),
        *_WRITE_MODES[1:],
    ],
)
def test_write_pandas_empty_table_name(
    conn: snowflake.connector.SnowflakeConnection, kwargs: dict, quote_identifiers: bool
):
    with conn.cursor() as cur:
        cur.execute("create table t (ID int)")
        cur.execute("insert into t values (99)")

        # the connector writes the empty table name, so the location doesn't name the table T
        with pytest.raises(snowflake.connector.errors.ProgrammingError):
            snowflake.connector.pandas_tools.write_pandas(
                conn, pd.DataFrame({"ID": [7]}), "", schema="T", quote_identifiers=quote_identifiers, **kwargs
            )

        assert cur.execute("select * from t").fetchall() == [(99,)]


@pytest.mark.parametrize("kwargs", _WRITE_MODES)
def test_write_pandas_unquoted_reserved_word_table_name(conn: snowflake.connector.SnowflakeConnection, kwargs: dict):
    with conn.cursor() as cur:
        cur.execute('create table "SELECT" (ID int)')
        cur.execute('insert into "SELECT" values (99)')

        # the connector binds the table name, so an unquoted reserved word names the table
        snowflake.connector.pandas_tools.write_pandas(
            conn, pd.DataFrame({"ID": [7]}), "select", quote_identifiers=False, **kwargs
        )

        assert cur.execute('select * from "SELECT" order by id').fetchall() == (
            [(7,)] if kwargs.get("overwrite") else [(7,), (99,)]
        )


# Snowflake creates the table IF NOT EXISTS, which a temporary "Mixed" doesn't stop, beside MIXED
_creates_behind_temporary_table = pytest.mark.xfail(
    reason='Snowflake creates an empty permanent "Mixed" behind the temporary one',
    raises=snowflake.connector.errors.ProgrammingError,
    strict=True,
)


@pytest.mark.parametrize(
    "kwargs",
    [
        {},
        pytest.param({"overwrite": True}, marks=_creates_behind_temporary_table if CONNECTOR_5 else ()),
        pytest.param({"auto_create_table": True}, marks=_creates_behind_temporary_table),
        pytest.param({"auto_create_table": True, "overwrite": True}, marks=_creates_beside_another_case),
    ],
)
def test_write_pandas_temporary_table_beside_another_case(conn: snowflake.connector.SnowflakeConnection, kwargs: dict):
    with conn.cursor() as cur:
        cur.execute("create table mixed (ID int)")
        cur.execute("insert into mixed values (99)")
        cur.execute('create temporary table "Mixed" (ID int)')
        cur.execute('insert into "Mixed" values (5)')
        overwrite, auto_create = kwargs.get("overwrite", False), kwargs.get("auto_create_table", False)

        # overwrite with auto_create_table drops the temporary table and renames a new permanent one to "Mixed"
        snowflake.connector.pandas_tools.write_pandas(conn, pd.DataFrame({"ID": [7]}), "Mixed", **kwargs)

        assert cur.execute('select * from "Mixed" order by id').fetchall() == ([(7,)] if overwrite else [(5,), (7,)])
        cur.execute('drop table "Mixed"')
        if (auto_create or (overwrite and CONNECTOR_5)) and not (overwrite and auto_create):
            # the connector creates the table IF NOT EXISTS, which the temporary table doesn't stop, so an empty
            # permanent one is left behind it
            assert cur.execute('select * from "Mixed"').fetchall() == []
        else:
            with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
                cur.execute('select * from "Mixed"')
            assert excinfo.value.errno == 2003
        assert cur.execute("select * from mixed").fetchall() == [(99,)]


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _column_names(cur: snowflake.connector.cursor.SnowflakeCursor, table: str) -> list[str]:
    return [row[0] for row in cur.execute(f"describe table {table}").fetchall()]


@pytest.mark.parametrize("column", ["A B", "SELECT", "my col", "a-b", "123", 'Q"T'])
@pytest.mark.parametrize("kwargs", _WRITE_MODES)
def test_write_pandas_quoted_column_name(conn: snowflake.connector.SnowflakeConnection, kwargs: dict, column: str):
    with conn.cursor() as cur:
        cur.execute(f"create table t ({_quote(column)} int)")
        cur.execute("insert into t values (99)")

        # the connector quotes each column name, so a name that isn't an identifier, or is a reserved word, is a column
        snowflake.connector.pandas_tools.write_pandas(conn, pd.DataFrame({column: [7]}), "T", **kwargs)

        assert cur.execute("select * from t order by 1").fetchall() == (
            [(7,)] if kwargs.get("overwrite") else [(7,), (99,)]
        )
        assert _column_names(cur, "t") == [column]


@pytest.mark.parametrize("column", ["A B", "SELECT"])
@pytest.mark.parametrize("kwargs", _WRITE_MODES[1:])
def test_write_pandas_creates_quoted_column_name(
    conn: snowflake.connector.SnowflakeConnection, kwargs: dict, column: str
):
    with conn.cursor() as cur:
        df = pd.DataFrame({column: [7]})

        if kwargs == {"overwrite": True} and not CONNECTOR_5:
            # connector 4.8.1 truncates the table, which doesn't exist
            with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
                snowflake.connector.pandas_tools.write_pandas(conn, df, "T", **kwargs)
            assert (excinfo.value.errno, excinfo.value.sqlstate) == (2003, "42S02")
            return

        # the connector creates the table, as connector 5 does for overwrite too, with each column name quoted
        snowflake.connector.pandas_tools.write_pandas(conn, df, "T", **kwargs)

        assert cur.execute("select * from t").fetchall() == [(7,)]
        assert _column_names(cur, "t") == [column]


@pytest.mark.parametrize("kwargs", _WRITE_MODES)
def test_write_pandas_unquoted_column_name_not_an_identifier(
    conn: snowflake.connector.SnowflakeConnection, kwargs: dict
):
    with conn.cursor() as cur:
        cur.execute('create table t ("A B" int)')
        cur.execute("insert into t values (99)")

        # the connector refuses a column name it can't leave unquoted, before anything is created or written
        with pytest.raises(snowflake.connector.errors.ProgrammingError, match="unquoted identifier") as excinfo:
            snowflake.connector.pandas_tools.write_pandas(
                conn, pd.DataFrame({"A B": [7]}), "T", quote_identifiers=False, **kwargs
            )
        assert excinfo.value.errno == -1

        assert cur.execute("select * from t").fetchall() == [(99,)]


@pytest.mark.xfail(
    # the server runs the connector's own SQL, which fails as Snowflake's does
    not os.getenv("TEST_SERVER"),
    reason="Snowflake fails with 001003 (42000), a syntax error, for SELECT unquoted",
    strict=True,
)
@pytest.mark.parametrize("kwargs", _WRITE_MODES)
def test_write_pandas_unquoted_column_name_reserved_word(conn: snowflake.connector.SnowflakeConnection, kwargs: dict):
    with conn.cursor() as cur:
        cur.execute('create table t ("SELECT" int)')
        cur.execute("insert into t values (99)")

        # the connector leaves the column name unquoted in its CREATE TABLE and COPY INTO
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
            snowflake.connector.pandas_tools.write_pandas(
                conn, pd.DataFrame({"SELECT": [7]}), "T", quote_identifiers=False, **kwargs
            )
        assert (excinfo.value.errno, excinfo.value.sqlstate) == (1003, "42000")

        # connector 4.8.1 truncates the table before its COPY INTO fails
        assert cur.execute("select * from t").fetchall() == (
            [] if kwargs == {"overwrite": True} and not CONNECTOR_5 else [(99,)]
        )


@pytest.mark.parametrize("kwargs", _WRITE_MODES[:3])
def test_write_pandas_arrow_dtypes_into_existing_table(conn: snowflake.connector.SnowflakeConnection, kwargs: dict):
    with conn.cursor() as cur:
        cur.execute("create table t (ID int, D date, N number(10,2))")
        cur.execute("insert into t values (99, '2020-01-01', 9.99)")
        df = pd.DataFrame(
            {
                "ID": [7],
                "D": pd.Series([datetime.date(2025, 1, 1)], dtype=pd.ArrowDtype(pa.date32())),
                "N": pd.Series([Decimal("1.50")], dtype=pd.ArrowDtype(pa.decimal128(10, 2))),
            }
        )

        # the connector creates the table if it doesn't exist, which leaves this one, and its column types, as it is
        snowflake.connector.pandas_tools.write_pandas(conn, df, "T", **kwargs)

        written = [(7, datetime.date(2025, 1, 1), Decimal("1.50"))]
        assert cur.execute("select * from t order by id").fetchall() == (
            written if kwargs.get("overwrite") else [*written, (99, datetime.date(2020, 1, 1), Decimal("9.99"))]
        )


@pytest.mark.parametrize("kwargs", _WRITE_MODES[1:3])
def test_write_pandas_temporary_table_without_a_permanent_one(
    conn: snowflake.connector.SnowflakeConnection, kwargs: dict
):
    with conn.cursor() as cur:
        cur.execute("create temporary table t (ID int)")
        cur.execute("insert into t values (5)")

        snowflake.connector.pandas_tools.write_pandas(conn, pd.DataFrame({"ID": [7]}), "T", **kwargs)

        assert cur.execute("select * from t order by id").fetchall() == (
            [(7,)] if kwargs.get("overwrite") else [(5,), (7,)]
        )
        cur.execute("drop table t")
        if kwargs == {"overwrite": True} and not CONNECTOR_5:
            with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
                cur.execute("select * from t")
            assert excinfo.value.errno == 2003
        else:
            # the connector creates the table IF NOT EXISTS, which a temporary table doesn't stop, so an empty
            # permanent one is left behind it
            assert cur.execute("select * from t").fetchall() == []
