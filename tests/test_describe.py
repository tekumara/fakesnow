# ruff: noqa: E501

import pytest
import snowflake.connector
import snowflake.connector.cursor
import snowflake.connector.pandas_tools
from snowflake.connector.cursor import ResultMetadata


def test_describe(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute(
        """
        create or replace table example (
            XBOOLEAN BOOLEAN, XDOUBLE DOUBLE, XFLOAT FLOAT,
            XNUMBER82 NUMBER(8,2), XNUMBER NUMBER, XDECIMAL DECIMAL, XNUMERIC NUMERIC,
            XINT INT, XINTEGER INTEGER, XBIGINT BIGINT, XSMALLINT SMALLINT, XTINYINT TINYINT, XBYTEINT BYTEINT,
            XVARCHAR20 VARCHAR(20), XVARCHAR VARCHAR, XTEXT TEXT,
            XTIMESTAMP TIMESTAMP, XTIMESTAMP_NTZ TIMESTAMP_NTZ, XTIMESTAMP_NTZ9 TIMESTAMP_NTZ(9), XTIMESTAMP_TZ TIMESTAMP_TZ, XTIMESTAMP_LTZ TIMESTAMP_LTZ, XDATE DATE, XTIME TIME,
            XBINARY BINARY, /* XARRAY ARRAY, XOBJECT OBJECT */ XVARIANT VARIANT
        )
        """
    )
    # for type_code mappings see indexes in FIELD_TYPES
    # https://github.com/snowflakedb/snowflake-connector-python/blob/2f346e490eb9e78e0c2e6c23ec55c3236fe4450b/src/snowflake/connector/constants.py#L126
    # fmt: off
    expected_metadata = [
        ResultMetadata(name='XBOOLEAN', type_code=13, display_size=None, internal_size=None, precision=None, scale=None, is_nullable=True),
        # TODO: is_nullable should be False for non-boolean columns
        ResultMetadata(name='XDOUBLE', type_code=1, display_size=None, internal_size=None, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='XFLOAT', type_code=1, display_size=None, internal_size=None, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='XNUMBER82', type_code=0, display_size=None, internal_size=None, precision=8, scale=2, is_nullable=True),
        ResultMetadata(name='XNUMBER', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
        ResultMetadata(name='XDECIMAL', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
        ResultMetadata(name='XNUMERIC', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
        ResultMetadata(name='XINT', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
        ResultMetadata(name='XINTEGER', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
        ResultMetadata(name='XBIGINT', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
        ResultMetadata(name='XSMALLINT', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
        ResultMetadata(name='XTINYINT', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
        ResultMetadata(name='XBYTEINT', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
        ResultMetadata(name='XVARCHAR20', type_code=2, display_size=20, internal_size=20, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='XVARCHAR', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='XTEXT', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='XTIMESTAMP', type_code=8, display_size=None, internal_size=None, precision=0, scale=9, is_nullable=True),
        ResultMetadata(name='XTIMESTAMP_NTZ', type_code=8, display_size=None, internal_size=None, precision=0, scale=9, is_nullable=True),
        ResultMetadata(name='XTIMESTAMP_NTZ9', type_code=8, display_size=None, internal_size=None, precision=0, scale=9, is_nullable=True),
        ResultMetadata(name='XTIMESTAMP_TZ', type_code=7, display_size=None, internal_size=None, precision=0, scale=9, is_nullable=True),
        ResultMetadata(name='XTIMESTAMP_LTZ', type_code=6, display_size=None, internal_size=None, precision=0, scale=9, is_nullable=True),
        ResultMetadata(name='XDATE', type_code=3, display_size=None, internal_size=None, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='XTIME', type_code=12, display_size=None, internal_size=None, precision=0, scale=9, is_nullable=True),
        ResultMetadata(name='XBINARY', type_code=11, display_size=None, internal_size=8388608, precision=None, scale=None, is_nullable=True),
        # TODO: handle ARRAY and OBJECT see https://github.com/tekumara/fakesnow/issues/26
        # ResultMetadata(name='XARRAY', type_code=10, display_size=None, internal_size=16777216, precision=None, scale=None, is_nullable=True),
        # ResultMetadata(name='XOBJECT', type_code=9, display_size=None, internal_size=None, precision=None, scale=None, is_nullable=True),
        ResultMetadata(name='XVARIANT', type_code=5, display_size=None, internal_size=None, precision=None, scale=None, is_nullable=True),
    ]
    # fmt: on

    assert cur.describe("select * from example") == expected_metadata
    cur.execute("select * from example")
    assert cur.description == expected_metadata

    # test with params
    assert cur.describe("select * from example where XNUMBER = %s", (1,)) == expected_metadata
    cur.execute("select * from example where XNUMBER = %s", (1,))
    assert cur.description == expected_metadata


def test_describe_clears_previous_result(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("SELECT 1 AS old_col")
    old_sfqid = cur.sfqid
    desc = cur.describe("SELECT 'new' AS new_col")

    assert desc is not None
    assert [d.name for d in desc] == ["NEW_COL"]
    assert cur.description is not None
    assert [d.name for d in cur.description] == ["NEW_COL"]
    assert cur.sfqid is not None
    assert cur.sfqid != old_sfqid
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.fetchone()
    assert excinfo.value.errno == 252009


def test_describe_semi_structured_access(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    # test semi-structured ops return variant ie: type_code=5
    # fmt: off
    assert (
        cur.describe("SELECT ['A', 'B'][0] as array_index, OBJECT_CONSTRUCT('k','v1')['k'] as object_key, ARRAY_CONSTRUCT('foo')::VARIANT[0] as variant_key")
        == [
            ResultMetadata(name="ARRAY_INDEX", type_code=5, display_size=None, internal_size=None, precision=None, scale=None, is_nullable=True),
            ResultMetadata(name="OBJECT_KEY", type_code=5, display_size=None, internal_size=None, precision=None, scale=None, is_nullable=True),
            ResultMetadata(name="VARIANT_KEY", type_code=5, display_size=None, internal_size=None, precision=None, scale=None, is_nullable=True),
        ]
    )
    # fmt: on


def test_describe_table(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute(
        """
        create or replace table example (
            XBOOLEAN BOOLEAN, XDOUBLE DOUBLE, XFLOAT FLOAT,
            XNUMBER82 NUMBER(8,2), XNUMBER NUMBER, XDECIMAL DECIMAL, XNUMERIC NUMERIC,
            XINT INT, XINTEGER INTEGER, XBIGINT BIGINT, XSMALLINT SMALLINT, XTINYINT TINYINT, XBYTEINT BYTEINT,
            XVARCHAR20 VARCHAR(20), XVARCHAR VARCHAR, XTEXT TEXT,
            XTIMESTAMP TIMESTAMP, XTIMESTAMP_NTZ TIMESTAMP_NTZ, XTIMESTAMP_NTZ9 TIMESTAMP_NTZ(9), XTIMESTAMP_TZ TIMESTAMP_TZ, XTIMESTAMP_LTZ TIMESTAMP_LTZ, XDATE DATE, XTIME TIME,
            XBINARY BINARY, /* XARRAY ARRAY, XOBJECT OBJECT */ XVARIANT VARIANT
        )
        """
    )
    # this table's columns shouldn't appear when describing the example table
    dcur.execute("create table derived as select XVARCHAR20 from example")

    common = {
        "kind": "COLUMN",
        "null?": "Y",
        "default": None,
        "primary key": "N",
        "unique key": "N",
        "check": None,
        "expression": None,
        "comment": None,
        "policy name": None,
        "privacy domain": None,
    }
    expected = [
        {"name": "XBOOLEAN", "type": "BOOLEAN", **common},
        {"name": "XDOUBLE", "type": "FLOAT", **common},
        {"name": "XFLOAT", "type": "FLOAT", **common},
        {"name": "XNUMBER82", "type": "NUMBER(8,2)", **common},
        {"name": "XNUMBER", "type": "NUMBER(38,0)", **common},
        {"name": "XDECIMAL", "type": "NUMBER(38,0)", **common},
        {"name": "XNUMERIC", "type": "NUMBER(38,0)", **common},
        {"name": "XINT", "type": "NUMBER(38,0)", **common},
        {"name": "XINTEGER", "type": "NUMBER(38,0)", **common},
        {"name": "XBIGINT", "type": "NUMBER(38,0)", **common},
        {"name": "XSMALLINT", "type": "NUMBER(38,0)", **common},
        {"name": "XTINYINT", "type": "NUMBER(38,0)", **common},
        {"name": "XBYTEINT", "type": "NUMBER(38,0)", **common},
        {"name": "XVARCHAR20", "type": "VARCHAR(20)", **common},
        {"name": "XVARCHAR", "type": "VARCHAR(16777216)", **common},
        {"name": "XTEXT", "type": "VARCHAR(16777216)", **common},
        {"name": "XTIMESTAMP", "type": "TIMESTAMP_NTZ(9)", **common},
        {"name": "XTIMESTAMP_NTZ", "type": "TIMESTAMP_NTZ(9)", **common},
        {"name": "XTIMESTAMP_NTZ9", "type": "TIMESTAMP_NTZ(9)", **common},
        {"name": "XTIMESTAMP_TZ", "type": "TIMESTAMP_TZ(9)", **common},
        {"name": "XTIMESTAMP_LTZ", "type": "TIMESTAMP_LTZ(9)", **common},
        {"name": "XDATE", "type": "DATE", **common},
        {"name": "XTIME", "type": "TIME(9)", **common},
        {"name": "XBINARY", "type": "BINARY(8388608)", **common},
        {"name": "XVARIANT", "type": "VARIANT", **common},
    ]

    assert dcur.execute("describe table example").fetchall() == expected
    assert dcur.execute("describe table schema1.example").fetchall() == expected
    assert dcur.execute("describe table db1.schema1.example").fetchall() == expected
    assert [r.name for r in (dcur.description or ())] == [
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

    assert dcur.execute("describe table db1.schema1.derived").fetchall() == [
        {"name": "XVARCHAR20", "type": "VARCHAR(20)", **common},
    ]

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute("describe table this_does_not_exist")

    # TODO: actual snowflake error is:
    # 002003 (42S02): SQL compilation error:
    # Table 'THIS_DOES_NOT_EXIST' does not exist or not authorized.
    assert "002003 (42S02): Catalog Error: Table with name THIS_DOES_NOT_EXIST does not exist!" in str(excinfo.value)


def test_describe_table_multi_column_primary_key(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create table example (id int, version int, name varchar, primary key (id, version))")

    dcur.execute("describe table example")

    assert [(row["name"], row["primary key"]) for row in dcur.fetchall()] == [
        ("ID", "Y"),
        ("VERSION", "Y"),
        ("NAME", "N"),
    ]


def test_describe_table_unique_key(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create table example (id int primary key, code varchar unique, name varchar)")

    dcur.execute("describe table example")

    assert [(row["name"], row["unique key"]) for row in dcur.fetchall()] == [
        ("ID", "N"),
        ("CODE", "Y"),
        ("NAME", "N"),
    ]


def test_describe_table_keys_ignore_same_named_table_in_other_schema(
    dcur: snowflake.connector.cursor.DictCursor,
) -> None:
    dcur.execute("create table example (id int, code varchar)")
    dcur.execute("create schema other")
    dcur.execute("create table other.example (id int primary key, code varchar unique)")

    dcur.execute("describe table schema1.example")

    assert [(row["name"], row["primary key"], row["unique key"]) for row in dcur.fetchall()] == [
        ("ID", "N", "N"),
        ("CODE", "N", "N"),
    ]


def test_describe_table_temporary_table_keys(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create temporary table example (id int primary key, code varchar unique, name varchar)")

    dcur.execute("describe table example")

    assert [(row["name"], row["primary key"], row["unique key"]) for row in dcur.fetchall()] == [
        ("ID", "Y", "N"),
        ("CODE", "N", "Y"),
        ("NAME", "N", "N"),
    ]


@pytest.mark.parametrize("kind", ["", "TEMPORARY"], ids=["permanent", "temporary"])
def test_describe_table_temporal_precision(dcur: snowflake.connector.cursor.DictCursor, kind: str) -> None:
    dcur.execute(
        f"create {kind} table t_temporal "
        "(t0 time(0), t9 time(9), ts3 timestamp_ntz(3), ltz3 timestamp_ltz(3), tz6 timestamp_tz(6))"
    )
    dcur.execute("describe table t_temporal")

    assert [(row["name"], row["type"]) for row in dcur.fetchall()] == [
        ("T0", "TIME(0)"),
        ("T9", "TIME(9)"),
        ("TS3", "TIMESTAMP_NTZ(3)"),
        ("LTZ3", "TIMESTAMP_LTZ(3)"),
        ("TZ6", "TIMESTAMP_TZ(6)"),
    ]


def test_describe_ctas_preserves_temporal_scale(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create table t_src (t0 time(0), ts3 timestamp_ntz(3), ltz3 timestamp_ltz(3), tz6 timestamp_tz(6))")
    dcur.execute("create table t_ctas as select * from t_src")
    dcur.execute("describe table t_ctas")

    assert [(row["name"], row["type"]) for row in dcur.fetchall()] == [
        ("T0", "TIME(0)"),
        ("TS3", "TIMESTAMP_NTZ(3)"),
        ("LTZ3", "TIMESTAMP_LTZ(3)"),
        ("TZ6", "TIMESTAMP_TZ(6)"),
    ]


def test_describe_view_preserves_temporal_scale(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create table t_vsrc (t0 time(0), ts3 timestamp_ntz(3), ltz3 timestamp_ltz(3), tz6 timestamp_tz(6))")
    dcur.execute("create view v_outer as select * from t_vsrc")
    dcur.execute("create view v_chained as select * from v_outer")
    dcur.execute("describe view v_chained")

    assert [(row["name"], row["type"]) for row in dcur.fetchall()] == [
        ("T0", "TIME(0)"),
        ("TS3", "TIMESTAMP_NTZ(3)"),
        ("LTZ3", "TIMESTAMP_LTZ(3)"),
        ("TZ6", "TIMESTAMP_TZ(6)"),
    ]


def test_describe_ctas_expression_temporal_scale(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute(
        "create table t_expr (ts0 timestamp_ntz(0), ts3 timestamp_ntz(3), "
        "ts9 timestamp_ntz(9), ltz3 timestamp_ltz(3), tz6 timestamp_tz(6))"
    )
    dcur.execute(
        """
        create table t_expr_ctas as
        select
            coalesce(null, ts3) as c_null_ts3,
            coalesce(ts0, ts3) as c_ts0_ts3,
            coalesce(ts9, ts3) as c_ts9_ts3,
            coalesce(ltz3, tz6) as c_ltz3_tz6,
            cast('2020-01-01 00:00:01' as timestamp_ntz(3)) as cast_ts3,
            cast('12:34:56' as time(0)) as cast_t0,
            date_trunc('day', ts3) as dt_ts3,
            lag(ts3, 1) over (order by ts3) as lag_ts3
        from t_expr
        """
    )
    dcur.execute("describe table t_expr_ctas")

    assert [(row["name"], row["type"]) for row in dcur.fetchall()] == [
        ("C_NULL_TS3", "TIMESTAMP_NTZ(3)"),
        ("C_TS0_TS3", "TIMESTAMP_NTZ(3)"),
        ("C_TS9_TS3", "TIMESTAMP_NTZ(9)"),
        ("C_LTZ3_TZ6", "TIMESTAMP_TZ(6)"),
        ("CAST_TS3", "TIMESTAMP_NTZ(3)"),
        ("CAST_T0", "TIME(0)"),
        ("DT_TS3", "TIMESTAMP_NTZ(9)"),
        ("LAG_TS3", "TIMESTAMP_NTZ(3)"),
    ]


def test_describe_query_temporal_scale(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_qscale (t0 time(0), ts3 timestamp_ntz(3), ltz3 timestamp_ltz(3), tz6 timestamp_tz(6))")
    sql = "select t0, ts3, ltz3, tz6 from t_qscale"
    expected = [("T0", 12, 0), ("TS3", 8, 3), ("LTZ3", 6, 3), ("TZ6", 7, 6)]

    described = cur.describe(sql)
    assert described is not None
    assert [(d.name, d.type_code, d.scale) for d in described] == expected

    cur.execute(sql)
    assert cur.description is not None
    assert [(d.name, d.type_code, d.scale) for d in cur.description] == expected


def test_describe_table_temporal_precision_ctas(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute(
        "create table t_temporal_ctas as "
        "select cast('01:02:03' as time(0)) as t0, "
        "cast('2024-01-02 03:04:05+00:00' as timestamp_tz(6)) as tz6"
    )
    dcur.execute("describe table t_temporal_ctas")

    assert [(row["name"], row["type"]) for row in dcur.fetchall()] == [
        ("T0", "TIME(0)"),
        ("TZ6", "TIMESTAMP_TZ(6)"),
    ]


def test_describe_temporary_table_alter_add_multiple_columns(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create temp table example (x varchar(10))")
    dcur.execute("alter table example add column y varchar(20), z varchar(30)")
    dcur.execute("describe table example")

    assert [(row["name"], row["type"]) for row in dcur.fetchall()] == [
        ("X", "VARCHAR(10)"),
        ("Y", "VARCHAR(20)"),
        ("Z", "VARCHAR(30)"),
    ]


def test_describe_table_binary_length(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create table t_bin (b18 binary(18), vb16 varbinary(16), b binary)")
    dcur.execute("describe table t_bin")

    assert [(row["name"], row["type"]) for row in dcur.fetchall()] == [
        ("B18", "BINARY(18)"),
        ("VB16", "BINARY(16)"),
        ("B", "BINARY(8388608)"),
    ]


def test_describe_temporary_table_binary_length(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create temporary table t_bin_tmp (b18 binary(18), b binary)")
    dcur.execute("describe table t_bin_tmp")

    assert [(row["name"], row["type"]) for row in dcur.fetchall()] == [
        ("B18", "BINARY(18)"),
        ("B", "BINARY(8388608)"),
    ]


def test_describe_view(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute(
        """
        create or replace table example (
            XVARCHAR VARCHAR,
            XVARCHAR20 VARCHAR(20)
        )
        """
    )

    common = {
        "kind": "COLUMN",
        "null?": "Y",
        "default": None,
        "primary key": "N",
        "unique key": "N",
        "check": None,
        "expression": None,
        "comment": None,
        "policy name": None,
        "privacy domain": None,
    }
    expected = [
        {"name": "XVARCHAR", "type": "VARCHAR(16777216)", **common},
        {"name": "XVARCHAR20", "type": "VARCHAR(20)", **common},
    ]

    dcur.execute("create view v1 as select * from example")
    assert dcur.execute("describe view v1").fetchall() == expected
    assert [r.name for r in (dcur.description or ())] == [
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


## descriptions are needed for ipython-sql/jupysql which describes every statement
def test_description_create_drop_database(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create database example")
    assert dcur.fetchall() == [{"status": "Database EXAMPLE successfully created."}]
    assert dcur.description == [ResultMetadata(name='status', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True)]  # fmt: skip
    # TODO: support drop database
    # dcur.execute("drop database example")
    # assert dcur.fetchall() == [{"status": "EXAMPLE successfully dropped."}]
    # assert dcur.description == [ResultMetadata(name='status', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True)]


def test_description_create_drop_schema(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create schema example")
    assert dcur.fetchall() == [{"status": "Schema EXAMPLE successfully created."}]
    assert dcur.description == [ResultMetadata(name='status', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True)]  # fmt: skip
    # drop current schema
    dcur.execute("drop schema schema1")
    assert dcur.fetchall() == [{"status": "SCHEMA1 successfully dropped."}]
    assert dcur.description == [ResultMetadata(name='status', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True)]  # fmt: skip


def test_description_create_alter_drop_table(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create table example (x int)")
    assert dcur.fetchall() == [{"status": "Table EXAMPLE successfully created."}]
    assert dcur.description == [ResultMetadata(name='status', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True)]  # fmt: skip
    dcur.execute("alter table example add column name varchar(20)")
    assert dcur.fetchall() == [{"status": "Statement executed successfully."}]
    assert dcur.description == [ResultMetadata(name='status', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True)]  # fmt: skip
    dcur.execute("drop table example")
    assert dcur.fetchall() == [{"status": "EXAMPLE successfully dropped."}]
    assert dcur.description == [ResultMetadata(name='status', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True)]  # fmt: skip


@pytest.mark.parametrize("table_kind", ["table", "temporary table"])
def test_create_table_if_not_exists_status(dcur: snowflake.connector.cursor.DictCursor, table_kind: str):
    dcur.execute(f"create {table_kind} if not exists t (id int)")
    assert dcur.fetchall() == [{"status": "Table T successfully created."}]
    dcur.execute(f"create {table_kind} if not exists t (id int)")
    assert dcur.fetchall() == [{"status": "T already exists, statement succeeded."}]


@pytest.mark.parametrize("table_kind", ["table", "temporary table"])
def test_drop_table_if_exists_status(dcur: snowflake.connector.cursor.DictCursor, table_kind: str):
    dcur.execute(f"create {table_kind} t (id int)")
    dcur.execute("drop table if exists t")
    assert dcur.fetchall() == [{"status": "T successfully dropped."}]
    dcur.execute("drop table if exists t")
    assert dcur.fetchall() == [{"status": "Drop statement executed successfully (T already dropped)."}]


@pytest.mark.parametrize(
    ("setup_stmt", "target_stmt", "expected_kind"),
    [
        ("create view v as select 1 as id", "create table if not exists v (id int)", "VIEW"),
        ("create view v as select 1 as id", "create or replace table v (id int)", "VIEW"),
        ("create table t (id int)", "create view if not exists t as select 1 as id", "TABLE"),
        ("create table t (id int)", "create or replace view t as select 1 as id", "TABLE"),
    ],
)
def test_create_relation_kind_mismatch_error(
    cur: snowflake.connector.cursor.SnowflakeCursor,
    setup_stmt: str,
    target_stmt: str,
    expected_kind: str,
):
    cur.execute(setup_stmt)
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute(target_stmt)
    assert excinfo.value.errno == 1998
    assert excinfo.value.sqlstate == "42710"
    assert f"already exists as {expected_kind}" in str(excinfo.value)


def test_description_create_drop_view(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create view example(id) as select 1")
    assert dcur.fetchall() == [{"status": "View EXAMPLE successfully created."}]
    assert dcur.description == [ResultMetadata(name='status', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True)]  # fmt: skip
    dcur.execute("drop view example")
    assert dcur.fetchall() == [{"status": "EXAMPLE successfully dropped."}]
    assert dcur.description == [ResultMetadata(name='status', type_code=2, display_size=16777216, internal_size=16777216, precision=None, scale=None, is_nullable=True)]  # fmt: skip


def test_description_delete(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create table example (x int)")
    dcur.execute("insert into example values (1), (2), (3)")
    dcur.execute("delete from example where x>1")
    assert dcur.fetchall() == [{"number of rows deleted": 2}]
    # TODO: Snowflake is actually precision=19, is_nullable=False
    # fmt: off
    assert dcur.description == [
        ResultMetadata(name='number of rows deleted', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
    ]
    # fmt: on


def test_description_insert(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create table example (x int)")
    dcur.execute("insert into example values (1), (2)")
    assert dcur.fetchall() == [{"number of rows inserted": 2}]
    # TODO: Snowflake is actually precision=19, is_nullable=False
    assert dcur.description == [ResultMetadata(name='number of rows inserted', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True)]  # fmt: skip


def test_description_int128(dcur: snowflake.connector.cursor.DictCursor):
    # duckdb count_if returns int128 / hugeint
    dcur.execute("SELECT COUNT_IF(TRUE) AS n FROM (SELECT * FROM (VALUES (1), (2)))")

    # TODO: Snowflake is actually precision=13
    assert dcur.description == [ResultMetadata(name="N", type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True)]  # fmt: skip


def test_description_uint64(cur: snowflake.connector.cursor.DictCursor):
    cur.execute("""select array_size(parse_json('["a","b"]')) as c""")

    # TODO: Snowflake is actually precision=9
    assert cur.description == [ResultMetadata(name='C', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True)]  # fmt: skip


def test_description_select(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("SELECT DATEDIFF( DAY, '2023-04-02'::DATE, '2023-04-05'::DATE) as days")
    assert dcur.fetchall() == [{"DAYS": 3}]
    # TODO: Snowflake is actually precision=9, is_nullable=False
    # fmt: off
    assert dcur.description == [
        ResultMetadata(name='DAYS', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
    ]
    # fmt: on


def test_description_update(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create table example (x int)")
    dcur.execute("insert into example values (1), (2), (3)")
    dcur.execute("update example set x=420 where x > 1")
    assert dcur.fetchall() == [{"number of rows updated": 2, "number of multi-joined rows updated": 0}]
    # TODO: Snowflake is actually precision=19, is_nullable=False
    # fmt: off
    assert dcur.description == [
        ResultMetadata(name='number of rows updated', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True),
        ResultMetadata(name='number of multi-joined rows updated', type_code=0, display_size=None, internal_size=None, precision=38, scale=0, is_nullable=True)
    ]
    # fmt: on


def test_view_group_by_cast_preserves_varchar_length(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_gb_v (a varchar)")
    cur.execute(
        "create view v_gb_v as "
        "select cast(a as varchar(10)) as k, count(*) as n from t_gb_v group by cast(a as varchar(10))"
    )
    assert cur.execute("describe view v_gb_v").fetchall()[0][1] == "VARCHAR(10)"


def test_describe_ctas_unbounded_varchar_cast(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("create table t_v10 (v10 varchar(10))")
    dcur.execute("create table t_v_unbounded as select cast(v10 as varchar) as v_unbounded from t_v10")
    dcur.execute("describe table t_v_unbounded")
    assert [(row["name"], row["type"]) for row in dcur.fetchall()] == [("V_UNBOUNDED", "VARCHAR(16777216)")]


def test_union_varchar_exceeding_default_length_preserves_width(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    # Live Snowflake clamps DESCRIBE to VARCHAR(16777216) for views (even single-column) and CTAS,
    # while SELECT * from the union view still reports display_size=internal_size=33554432.
    cur.execute("create table t_big_v (a varchar(33554432), b varchar)")
    cur.execute("create view v_big_v as select a from t_big_v union all select b from t_big_v")
    cur.execute("select * from v_big_v")
    assert cur.description is not None
    assert (cur.description[0].display_size, cur.description[0].internal_size) == (33554432, 33554432)
