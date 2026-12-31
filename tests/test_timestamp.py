import datetime
from pathlib import Path
from typing import Any

import pytest
import snowflake.connector

import fakesnow

# see https://docs.snowflake.com/en/sql-reference/functions/to_timestamp
# snowflake returns naive timestamps (ie: no timezone)


def test_int_seconds_to_timestamp(cur: snowflake.connector.cursor.SnowflakeCursor):
    # to_timestamp, to_timestamp_ntz, ::timestamp and ::timestamp_ntz are all the same
    assert cur.execute("select 1748179630::timestamp").fetchall() == [(datetime.datetime(2025, 5, 25, 13, 27, 10),)]
    assert cur.execute("select 1748179630::timestamp_ntz").fetchall() == [(datetime.datetime(2025, 5, 25, 13, 27, 10),)]
    assert cur.execute("select to_timestamp(1748179630)").fetchall() == [(datetime.datetime(2025, 5, 25, 13, 27, 10),)]
    assert cur.execute("select to_timestamp_ntz(1748179630)").fetchall() == [
        (datetime.datetime(2025, 5, 25, 13, 27, 10),)
    ]

    cur.execute("create table example1 (ts int)")
    cur.execute("insert into example1 values (1748179630)")
    assert cur.execute(
        "select ts::timestamp as 1, ts::timestamp_ntz as 2,"
        "to_timestamp(ts) as 3, to_timestamp_ntz(ts) as 4 from example1"
    ).fetchall() == [
        (
            datetime.datetime(2025, 5, 25, 13, 27, 10),
            datetime.datetime(2025, 5, 25, 13, 27, 10),
            datetime.datetime(2025, 5, 25, 13, 27, 10),
            datetime.datetime(2025, 5, 25, 13, 27, 10),
        )
    ]


def test_milliseconds_to_timestamp_with_scale(cur: snowflake.connector.cursor.SnowflakeCursor):
    assert cur.execute("select to_timestamp(1748179630122, 3)").fetchall() == [
        (datetime.datetime(2025, 5, 25, 13, 27, 10, microsecond=122000),)
    ]


def test_microseconds_to_timestamp_with_scale(cur: snowflake.connector.cursor.SnowflakeCursor):
    assert cur.execute("select to_timestamp_ntz(1748179630212333, 6)").fetchall() == [
        (datetime.datetime(2025, 5, 25, 13, 27, 10, microsecond=212333),)
    ]


def test_string_seconds_to_timestamp(cur: snowflake.connector.cursor.SnowflakeCursor):
    assert cur.execute("select '1748179630'::timestamp").fetchall() == [(datetime.datetime(2025, 5, 25, 13, 27, 10),)]


def test_json_field_seconds_to_timestamp(cur: snowflake.connector.cursor.SnowflakeCursor):
    query = "select parse_json('{\"ts\": 1748179630}'):ts::timestamp_ntz"
    assert cur.execute(query).fetchall() == [(datetime.datetime(2025, 5, 25, 13, 27, 10),)]
    query = "select to_timestamp_ntz(parse_json('{\"ts\": 1748179630}'):ts)"
    assert cur.execute(query).fetchall() == [(datetime.datetime(2025, 5, 25, 13, 27, 10),)]


def test_string_datetime_to_timestamp(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("SELECT to_timestamp('2013-04-05 01:02:03')")
    assert cur.fetchall() == [(datetime.datetime(2013, 4, 5, 1, 2, 3),)]

    cur.execute("SELECT to_timestamp_ntz('2013-04-05 01:02:03')")
    assert cur.fetchall() == [(datetime.datetime(2013, 4, 5, 1, 2, 3),)]


def test_timestamp_tz_with_offset(cur: snowflake.connector.cursor.SnowflakeCursor):
    # snowflake accepts a numeric utc offset, with or without a space before it, and in
    # both TZH:TZM and TZHTZM forms. see
    # https://docs.snowflake.com/en/sql-reference/date-time-input-output
    for literal in [
        "2026-01-01 10:00:00 +09:00",
        "2026-01-01 10:00:00+09:00",
        "2026-01-01 10:00:00 +0900",
        "2026-01-01T10:00:00+09:00",
    ]:
        assert cur.execute(f"select '{literal}'::timestamp_tz").fetchall() == [
            (datetime.datetime(2026, 1, 1, 10, 0, tzinfo=datetime.timezone(datetime.timedelta(hours=9))),)
        ], literal

    assert cur.execute("select '2026-01-01 10:00:00 -0700'::timestamp_tz").fetchall() == [
        (datetime.datetime(2026, 1, 1, 10, 0, tzinfo=datetime.timezone(datetime.timedelta(hours=-7))),)
    ]

    assert cur.execute("select to_timestamp_tz('2026-01-01 10:00:00 +09:00')").fetchall() == [
        (datetime.datetime(2026, 1, 1, 10, 0, tzinfo=datetime.timezone(datetime.timedelta(hours=9))),)
    ]


def test_timestamp_tz_with_unrecognised_zone(cur: snowflake.connector.cursor.SnowflakeCursor):
    # snowflake only takes numeric offsets here, a zone name is an error not a failure
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("select '2026-01-01 10:00:00 Not/AZone'::timestamp_tz")

    assert excinfo.value.sqlstate == "22007"


# CONVERT_TIMEZONE(<target_tz>, <ts>) returns a TIMESTAMP_TZ in the target zone, so TZH and TZM
# format that zone's offset at the instant, including daylight saving time and half-hour zones.
# see https://docs.snowflake.com/en/sql-reference/functions/convert_timezone
@pytest.mark.parametrize(
    ("zone", "instant", "expected"),
    [
        ("America/New_York", "2024-01-15 15:00:00 +00:00", "2024-01-15T10:00:00-05:00"),
        ("America/New_York", "2024-07-15 15:00:00 +00:00", "2024-07-15T11:00:00-04:00"),
        ("Asia/Kolkata", "2024-01-15 15:00:00 +00:00", "2024-01-15T20:30:00+05:30"),
        ("UTC", "2024-01-15 15:00:00 +02:00", "2024-01-15T13:00:00Z"),
    ],
)
def test_convert_timezone_to_char_offset(
    cur: snowflake.connector.cursor.SnowflakeCursor, zone: str, instant: str, expected: str
):
    sql = f"""
        select to_varchar(convert_timezone('{zone}', '{instant}'::timestamp_tz), 'YYYY-MM-DD"T"HH24:MI:SSTZH:TZM')
    """
    assert cur.execute(sql).fetchall() == [(expected,)]


def test_convert_timezone_to_char_offset_without_colon(cur: snowflake.connector.cursor.SnowflakeCursor):
    sql = """
        select
            to_char(convert_timezone('America/New_York', '2024-01-15 15:00:00 +00:00'::timestamp_tz), 'HH24:MI TZHTZM'),
            to_char(convert_timezone('Asia/Kolkata', '2024-01-15 15:00:00 +00:00'::timestamp_tz), 'HH24:MI TZHTZM')
    """
    assert cur.execute(sql).fetchall() == [("10:00 -0500", "20:30 +0530")]


def test_convert_timezone_to_char_offset_from_timestamp_ntz(cur: snowflake.connector.cursor.SnowflakeCursor):
    # a TIMESTAMP_NTZ is read as a wall-clock time in the session time zone (UTC)
    sql = """
        select to_varchar(
            convert_timezone('America/New_York', '2024-01-15 15:00:00'::timestamp_ntz),
            'YYYY-MM-DD"T"HH24:MI:SSTZH:TZM'
        )
    """
    assert cur.execute(sql).fetchall() == [("2024-01-15T10:00:00-05:00",)]


@pytest.mark.parametrize(
    ("zone", "instant", "fmt"),
    [
        ("'America/New_York'", "null::timestamp_tz", "HH24:MI TZH:TZM"),
        ("null", "'2024-01-15 15:00:00 +00:00'::timestamp_tz", "TZH:TZM"),
    ],
)
def test_convert_timezone_to_char_offset_null(
    cur: snowflake.connector.cursor.SnowflakeCursor, zone: str, instant: str, fmt: str
):
    sql = f"select to_varchar(convert_timezone({zone}, {instant}), '{fmt}')"
    assert cur.execute(sql).fetchall() == [(None,)]


def _col_types(description: list[snowflake.connector.cursor.ResultMetadata] | None) -> list[tuple[str, int]]:
    assert description is not None
    return [(d.name, d.type_code) for d in description]


def test_timestamp_ltz_and_tz_cast_description(cur: snowflake.connector.cursor.SnowflakeCursor):
    sql = "select '2026-10-26 01:02:03'::timestamp_ltz as l, '2026-10-26 01:02:03'::timestamp_tz as z"
    cur.execute(sql)
    assert _col_types(cur.description) == [("L", 6), ("Z", 7)]
    assert _col_types(cur.describe(sql)) == [("L", 6), ("Z", 7)]

    cur.execute("select null::timestamp_ltz as l, null::timestamp_tz as z")
    assert _col_types(cur.description) == [("L", 6), ("Z", 7)]

    cur.execute(
        "select ('2026-10-26 01:02:03'::timestamp_tz)::timestamp_ltz as downcast, "
        "('2026-10-26 01:02:03'::timestamp_ltz)::timestamp_tz as upcast"
    )
    assert _col_types(cur.description) == [("DOWNCAST", 6), ("UPCAST", 7)]


def test_to_timestamp_ltz_and_tz(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select to_timestamp_ltz('2026-10-26 01:02:03') as l, to_timestamp_tz('2026-10-26 01:02:03') as z")
    assert _col_types(cur.description) == [("L", 6), ("Z", 7)]

    cur.execute("select to_timestamp_ltz(1748179630) as l, to_timestamp_tz(1748179630) as z")
    assert _col_types(cur.description) == [("L", 6), ("Z", 7)]
    expected_dt = datetime.datetime(2025, 5, 25, 13, 27, 10, tzinfo=datetime.UTC)
    assert cur.fetchall() == [(expected_dt, expected_dt)]

    cur.execute("select to_timestamp_ltz(123, 2) as l, to_timestamp_tz(123, 1) as z, to_timestamp_ltz(123.45, 0) as f")
    assert _col_types(cur.description) == [("L", 6), ("Z", 7), ("F", 6)]
    assert cur.fetchall() == [
        (
            datetime.datetime(1970, 1, 1, 0, 0, 1, 230000, tzinfo=datetime.UTC),
            datetime.datetime(1970, 1, 1, 0, 0, 12, 300000, tzinfo=datetime.UTC),
            datetime.datetime(1970, 1, 1, 0, 2, 3, 450000, tzinfo=datetime.UTC),
        )
    ]


def test_to_timestamp_formatted_and_try(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute(
        "select to_timestamp_ltz('2026-10-26', 'YYYY-MM-DD') as l, "
        "to_timestamp_tz('2026-10-26', 'YYYY-MM-DD') as z, "
        "try_to_timestamp_tz('2026-10-26', 'YYYY-MM-DD') as tz_ok, "
        "try_to_timestamp_tz('bad', 'YYYY-MM-DD') as tz_bad"
    )
    assert _col_types(cur.description) == [("L", 6), ("Z", 7), ("TZ_OK", 7), ("TZ_BAD", 7)]
    expected_day = datetime.datetime(2026, 10, 26, 0, 0, tzinfo=datetime.UTC)
    assert cur.fetchall() == [(expected_day, expected_day, expected_day, None)]

    cur.execute(
        "select try_to_timestamp_ltz('1700000000') as l, "
        "try_to_timestamp_tz('1700000000') as z, "
        "try_to_timestamp_tz('not-a-ts') as bad"
    )
    assert _col_types(cur.description) == [("L", 6), ("Z", 7), ("BAD", 7)]
    expected_epoch = datetime.datetime(2023, 11, 14, 22, 13, 20, tzinfo=datetime.UTC)
    assert cur.fetchall() == [(expected_epoch, expected_epoch, None)]


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("1700000000123", datetime.datetime(2023, 11, 14, 22, 13, 20, 123000, tzinfo=datetime.UTC)),
        ("1700000000123456", datetime.datetime(2023, 11, 14, 22, 13, 20, 123456, tzinfo=datetime.UTC)),
        ("1700000000123456789", datetime.datetime(2023, 11, 14, 22, 13, 20, 123456, tzinfo=datetime.UTC)),
        ("31535999999", datetime.datetime(2969, 5, 2, 23, 59, 59, tzinfo=datetime.UTC)),
        ("31536000000", datetime.datetime(1971, 1, 1, 0, 0, tzinfo=datetime.UTC)),
        ("-31535999999", datetime.datetime(970, 8, 31, 0, 0, 1, tzinfo=datetime.UTC)),
        ("-31536000000", datetime.datetime(1969, 1, 1, 0, 0, tzinfo=datetime.UTC)),
        ("31535999999999", datetime.datetime(2969, 5, 2, 23, 59, 59, 999000, tzinfo=datetime.UTC)),
        ("31536000000000", datetime.datetime(1971, 1, 1, 0, 0, tzinfo=datetime.UTC)),
        ("31536000000000000", datetime.datetime(1971, 1, 1, 0, 0, tzinfo=datetime.UTC)),
    ],
)
def test_try_to_timestamp_epoch_string_magnitudes(
    cur: snowflake.connector.cursor.SnowflakeCursor, raw: str, expected: datetime.datetime
):
    cur.execute(f"select try_to_timestamp_ltz('{raw}'), try_to_timestamp_tz('{raw}')")
    assert cur.fetchall() == [(expected, expected)]


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (" 1700000000000 ", datetime.datetime(2023, 11, 14, 22, 13, 20, tzinfo=datetime.UTC)),
        ("+1700000000000", datetime.datetime(2023, 11, 14, 22, 13, 20, tzinfo=datetime.UTC)),
        ("1700000000.5", None),
        ("999999999999999999999999999999", None),
    ],
)
def test_try_to_timestamp_epoch_string_parsing_edge_cases(
    cur: snowflake.connector.cursor.SnowflakeCursor, raw: str, expected: datetime.datetime | None
):
    cur.execute(f"select try_to_timestamp_ltz('{raw}'), try_to_timestamp_tz('{raw}')")
    assert cur.fetchall() == [(expected, expected)]


def test_to_timestamp_epoch_string_magnitudes(cur: snowflake.connector.cursor.SnowflakeCursor):
    expected = datetime.datetime(2023, 11, 14, 22, 13, 20, tzinfo=datetime.UTC)
    cur.execute("select to_timestamp_ltz('1700000000000') as l_ms, to_timestamp_tz('1700000000000000') as z_us")
    assert _col_types(cur.description) == [("L_MS", 6), ("Z_US", 7)]
    assert cur.fetchall() == [(expected, expected)]


def test_to_timestamp_tz_variant_number_vs_string(cur: snowflake.connector.cursor.SnowflakeCursor):
    expected_seconds = datetime.datetime(2969, 5, 3, 0, 0, tzinfo=datetime.UTC)
    expected_millis = datetime.datetime(1971, 1, 1, 0, 0, tzinfo=datetime.UTC)
    cur.execute(
        "select "
        "to_timestamp_tz(parse_json('31536000000')), "
        "to_timestamp_tz(parse_json('{\"ts\": 31536000000}'):ts), "
        "to_timestamp_tz(parse_json('\"31536000000\"')), "
        "to_timestamp_tz(parse_json('null'))"
    )
    assert cur.fetchall() == [(expected_seconds, expected_seconds, expected_millis, None)]


@pytest.mark.parametrize("raw", ["true", "false"])
def test_to_timestamp_tz_variant_rejects_boolean(cur: snowflake.connector.cursor.SnowflakeCursor, raw: str):
    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        cur.execute(f"select to_timestamp_tz(parse_json('{raw}'))")


def test_convert_timezone_two_arg_returns_timestamp_tz(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute(
        "select convert_timezone('UTC', '2026-10-26 01:02:03'::timestamp_ntz) as two_arg, "
        "convert_timezone('UTC', 'America/New_York', '2026-10-26 01:02:03'::timestamp_ntz) as three_arg"
    )
    assert _col_types(cur.description) == [("TWO_ARG", 7), ("THREE_ARG", 8)]


def test_convert_timezone_two_arg_preserves_instant_and_type_for_timestamp_columns(
    cur: snowflake.connector.cursor.SnowflakeCursor,
):
    cur.execute("create temporary table t_ctz (ntz timestamp_ntz, ltz timestamp_ltz, tz timestamp_tz)")
    cur.execute(
        "insert into t_ctz values ("
        "'2024-01-15 15:00:00'::timestamp_ntz, "
        "'2024-01-15 15:00:00+00:00'::timestamp_ltz, "
        "'2024-01-15 15:00:00+00:00'::timestamp_tz)"
    )
    cur.execute(
        "select convert_timezone('America/New_York', ntz) as c_ntz, "
        "convert_timezone('America/New_York', ltz) as c_ltz, "
        "convert_timezone('America/New_York', tz) as c_tz from t_ctz"
    )
    assert _col_types(cur.description) == [("C_NTZ", 7), ("C_LTZ", 7), ("C_TZ", 7)]
    expected_utc = datetime.datetime(2024, 1, 15, 15, 0, tzinfo=datetime.UTC)
    row = cur.fetchone()
    assert row is not None
    assert [v.astimezone(datetime.UTC) for v in row] == [expected_utc, expected_utc, expected_utc]


def test_convert_timezone_to_char_without_offset_uses_target_zone(cur: snowflake.connector.cursor.SnowflakeCursor):
    sql = (
        "select to_varchar(convert_timezone('America/New_York', '2024-01-15 15:00:00 +00:00'::timestamp_tz), 'HH24:MI')"
    )
    assert cur.execute(sql).fetchall() == [("10:00",)]


@pytest.mark.xfail(
    raises=AssertionError,
    reason="DuckDB TIMESTAMPTZ stores only UTC instants without per-value offsets",
)
def test_convert_timezone_two_arg_preserves_offset_and_local_date(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute(
        "select convert_timezone('America/New_York', '2024-01-15 01:00:00+00:00'::timestamp_tz), "
        "cast(convert_timezone('America/New_York', '2024-01-15 01:00:00+00:00'::timestamp_tz) as date)"
    )
    row = cur.fetchone()
    assert row is not None
    ts, local_date = row
    assert ts.utcoffset() == datetime.timedelta(hours=-5)
    assert local_date == datetime.date(2024, 1, 14)


def test_convert_timezone_two_arg_rejects_invalid_zone(cur: snowflake.connector.cursor.SnowflakeCursor):
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("select convert_timezone('Not/AZone', '2024-01-15 15:00:00+00:00'::timestamp_tz)")

    assert excinfo.value.errno == 100094
    assert excinfo.value.sqlstate == "22000"
    assert excinfo.value.msg == "100094 (22000): Unknown timezone: 'Not/AZone'"


def test_current_timestamp_is_ltz(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select current_timestamp() as c")
    assert _col_types(cur.description) == [("C", 6)]


def test_timestamp_ltz_table_metadata(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table t_ltz (l timestamp_ltz, z timestamp_tz, n timestamp_ntz)")
    cur.execute("select * from t_ltz")
    assert _col_types(cur.description) == [("L", 6), ("Z", 7), ("N", 8)]

    cur.execute("describe table t_ltz")
    assert [(r[0], r[1]) for r in cur.fetchall()] == [
        ("L", "TIMESTAMP_LTZ(9)"),
        ("Z", "TIMESTAMP_TZ(9)"),
        ("N", "TIMESTAMP_NTZ(9)"),
    ]

    cur.execute(
        "select column_name, data_type from information_schema.columns "
        "where table_name = 'T_LTZ' order by ordinal_position"
    )
    assert cur.fetchall() == [("L", "TIMESTAMP_LTZ"), ("Z", "TIMESTAMP_TZ"), ("N", "TIMESTAMP_NTZ")]

    cur.execute("show columns in table t_ltz")
    assert [(r[2], r[3]) for r in cur.fetchall()] == [
        ("L", '{"type":"TIMESTAMP_LTZ","precision":0,"scale":9,"nullable":true}'),
        ("Z", '{"type":"TIMESTAMP_TZ","precision":0,"scale":9,"nullable":true}'),
        ("N", '{"type":"TIMESTAMP_NTZ","precision":0,"scale":9,"nullable":true}'),
    ]


def test_timestamp_ltz_ctas(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table src (l timestamp_ltz, z timestamp_tz)")
    cur.execute("insert into src values ('2026-10-26 01:02:03', '2026-10-26 01:02:03+00:00')")

    cur.execute("create table from_ctas as select l, z, '2026-10-26 01:02:03'::timestamp_ltz as l2 from src")
    cur.execute("select * from from_ctas")
    assert _col_types(cur.description) == [("L", 6), ("Z", 7), ("L2", 6)]
    cur.execute("describe table from_ctas")
    assert [(r[0], r[1]) for r in cur.fetchall()] == [
        ("L", "TIMESTAMP_LTZ(9)"),
        ("Z", "TIMESTAMP_TZ(9)"),
        ("L2", "TIMESTAMP_LTZ(9)"),
    ]


def test_timestamp_ltz_view(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table src (l timestamp_ltz, z timestamp_tz)")
    cur.execute("create view v_src as select l, z, '2026-10-26 01:02:03'::timestamp_ltz as l2 from src")
    cur.execute("select * from v_src")
    assert _col_types(cur.description) == [("L", 6), ("Z", 7), ("L2", 6)]
    cur.execute("describe view v_src")
    assert [(r[0], r[1]) for r in cur.fetchall()] == [
        ("L", "TIMESTAMP_LTZ(9)"),
        ("Z", "TIMESTAMP_TZ(9)"),
        ("L2", "TIMESTAMP_LTZ(9)"),
    ]


def test_timestamp_ltz_like_and_clone(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table src (l timestamp_ltz, z timestamp_tz)")

    cur.execute("create table from_like like src")
    cur.execute("select * from from_like")
    assert _col_types(cur.description) == [("L", 6), ("Z", 7)]

    cur.execute("create table from_clone clone src")
    cur.execute("select * from from_clone")
    assert _col_types(cur.description) == [("L", 6), ("Z", 7)]


def test_timestamp_ltz_temp_table(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create temporary table tmp_ltz (l timestamp_ltz, z timestamp_tz)")
    cur.execute("select * from tmp_ltz")
    assert _col_types(cur.description) == [("L", 6), ("Z", 7)]
    assert _col_types(cur.describe("select * from tmp_ltz")) == [("L", 6), ("Z", 7)]


def test_timestamp_tz_temp_table_self_replace(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create temporary table tmp_self (l timestamp_ltz, z timestamp_tz)")
    cur.execute("create or replace temporary table tmp_self as select * from tmp_self")
    cur.execute("select * from tmp_self")
    assert _col_types(cur.description) == [("L", 6), ("Z", 7)]


def test_timestamp_ltz_chained_view_and_clean_table_view(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table base_ts (l timestamp_ltz, z timestamp_tz)")
    cur.execute("create view v_table as select l, z from base_ts")
    cur.execute("select view_definition from information_schema.views where table_name = 'V_TABLE'")
    (view_def,) = cur.fetchall()[0]
    assert "_fs_ltz" not in view_def.lower()
    assert "_fs_tz" not in view_def.lower()

    cur.execute(
        "create view v_lit as select '2026-10-26 01:02:03'::timestamp_ltz as l, "
        "'2026-10-26 01:02:03'::timestamp_tz as z"
    )
    cur.execute("create view v_chained as select * from v_lit")
    cur.execute("select * from v_chained")
    assert _col_types(cur.description) == [("L", 6), ("Z", 7)]


def test_timestamp_ltz_alter_view_rename(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute(
        "create view v_orig as select '2026-10-26 01:02:03'::timestamp_ltz as l, "
        "'2026-10-26 01:02:03'::timestamp_tz as z"
    )
    cur.execute("alter view v_orig rename to v_renamed")
    cur.execute("select * from v_renamed")
    assert _col_types(cur.description) == [("L", 6), ("Z", 7)]
    cur.execute("describe view v_renamed")
    assert [(r[0], r[1]) for r in cur.fetchall()] == [("L", "TIMESTAMP_LTZ(9)"), ("Z", "TIMESTAMP_TZ(9)")]


def test_alter_view_rejects_temp_table(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create temporary table tmp_not_view (z timestamp_tz)")
    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        cur.execute("alter view tmp_not_view rename to tmp_renamed")
    cur.execute("select * from tmp_not_view")
    assert _col_types(cur.description) == [("Z", 7)]


def test_timestamp_ltz_alter_if_exists_missing_preserves_target(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table existing_ts (l timestamp_ltz, z timestamp_tz)")
    cur.execute("alter table if exists missing_tbl rename to existing_ts")
    cur.execute("select * from existing_ts")
    assert _col_types(cur.description) == [("L", 6), ("Z", 7)]


def test_timestamp_ltz_alter_table(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table t_alter (id int)")
    cur.execute("alter table t_alter add column z timestamp_tz")
    cur.execute("select z from t_alter")
    assert _col_types(cur.description) == [("Z", 7)]

    cur.execute("alter table t_alter rename column z to z_renamed")
    cur.execute("select z_renamed from t_alter")
    assert _col_types(cur.description) == [("Z_RENAMED", 7)]

    cur.execute("alter table t_alter drop column z_renamed")
    cur.execute("alter table t_alter add column z_renamed timestamp_ltz")
    cur.execute("select z_renamed from t_alter")
    assert _col_types(cur.description) == [("Z_RENAMED", 6)]


def test_timestamp_alter_add_column_if_not_exists_preserves_existing(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table t_add_ex (l timestamp_ltz, n timestamp_ntz)")
    cur.execute("alter table t_add_ex add column if not exists l timestamp_tz")
    cur.execute("alter table t_add_ex add column if not exists n timestamp_tz")
    cur.execute("select l, n, coalesce(n, current_timestamp()) as c from t_add_ex")
    assert _col_types(cur.description) == [("L", 6), ("N", 8), ("C", 6)]
    cur.execute("describe table t_add_ex")
    assert [(r[0], r[1]) for r in cur.fetchall()] == [("L", "TIMESTAMP_LTZ(9)"), ("N", "TIMESTAMP_NTZ(9)")]


def test_timestamp_ltz_functions_and_windows(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table t_expr (l timestamp_ltz, z timestamp_tz)")
    cur.execute("insert into t_expr values ('2026-10-26 01:02:03', '2026-10-26 01:02:03+00:00')")

    cur.execute("select min(l) as ml, max(z) as mz, min_by(l, z) as mbl, max_by(l, z) as mxbl from t_expr")
    assert _col_types(cur.description) == [("ML", 6), ("MZ", 7), ("MBL", 6), ("MXBL", 6)]

    cur.execute(
        "select date_trunc('day', l) as dtl, date_trunc('day', z) as dtz, "
        "dateadd('day', 1, l) as dal, lag(l) over (order by l) as lagl from t_expr"
    )
    assert _col_types(cur.description) == [("DTL", 6), ("DTZ", 7), ("DAL", 6), ("LAGL", 6)]


def test_timestamp_ltz_coercion_and_union(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table t_expr (l timestamp_ltz, z timestamp_tz)")
    cur.execute("insert into t_expr values ('2026-10-26 01:02:03', '2026-10-26 01:02:03+00:00')")

    cur.execute(
        "select coalesce(null, l) as cl, coalesce(l, z) as clz, coalesce(z, l) as czl, "
        "case when true then l else null end as casel, case when true then l else z end as caselz from t_expr"
    )
    assert _col_types(cur.description) == [
        ("CL", 6),
        ("CLZ", 7),
        ("CZL", 7),
        ("CASEL", 6),
        ("CASELZ", 7),
    ]

    cur.execute("select l from t_expr union all select l from t_expr")
    assert _col_types(cur.description) == [("L", 6)]

    cur.execute("select z from t_expr union all select l from t_expr")
    assert _col_types(cur.description) == [("Z", 7)]

    cur.execute("select null as x union all select l from t_expr")
    assert _col_types(cur.description) == [("X", 6)]

    cur.execute("select null::timestamp_tz as x union all select l from t_expr")
    assert _col_types(cur.description) == [("X", 7)]


def test_timestamp_ltz_cte_and_result_scan(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table t_expr (l timestamp_ltz, z timestamp_tz)")
    cur.execute("insert into t_expr values ('2026-10-26 01:02:03', '2026-10-26 01:02:03+00:00')")

    cur.execute("with c as (select l, z from t_expr) select l, z from c")
    assert _col_types(cur.description) == [("L", 6), ("Z", 7)]
    sfqid = cur.sfqid
    assert sfqid
    cur.execute(f"select * from table(result_scan('{sfqid}'))")
    assert _col_types(cur.description) == [("L", 6), ("Z", 7)]


def test_view_with_tz_cast_has_clean_definition(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create view v_tz_cast as select '2026-10-26 01:02:03'::timestamp_tz as ts")
    cur.execute("select view_definition from information_schema.views where table_name = 'V_TZ_CAST'")
    (view_def,) = cur.fetchall()[0]
    assert "_fs_tz" not in view_def.lower()
    assert "__fs_tz__" not in view_def.lower()

    cur.execute("select * from v_tz_cast")
    assert _col_types(cur.description) == [("TS", 7)]


def test_timestamp_tz_permanent_table_self_replace(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table t_self_perm (l timestamp_ltz, z timestamp_tz)")
    cur.execute("create or replace table t_self_perm as select * from t_self_perm")
    cur.execute("select * from t_self_perm")
    assert _col_types(cur.description) == [("L", 6), ("Z", 7)]
    cur.execute("describe table t_self_perm")
    assert [(r[0], r[1]) for r in cur.fetchall()] == [("L", "TIMESTAMP_LTZ(9)"), ("Z", "TIMESTAMP_TZ(9)")]


def test_view_downcast_preserves_ltz(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table t_down (z timestamp_tz)")
    cur.execute("create view v_down as select z::timestamp_ltz as l from t_down")
    cur.execute("select * from v_down")
    assert _col_types(cur.description) == [("L", 6)]
    cur.execute("describe view v_down")
    assert [(r[0], r[1]) for r in cur.fetchall()] == [("L", "TIMESTAMP_LTZ(9)")]


@pytest.mark.xfail(
    raises=pytest.fail.Exception,
    reason="fakesnow does not yet reject incompatible ALTER COLUMN SET DATA TYPE changes (Snowflake error 002108)",
)
@pytest.mark.parametrize(
    ("src_sql", "dst_sql", "src_fmt", "dst_fmt", "src_code"),
    [
        ("timestamp_tz", "timestamp_ltz", "TIMESTAMP_TZ(9)", "TIMESTAMP_LTZ(9)", 7),
        ("timestamp_tz", "varchar(20)", "TIMESTAMP_TZ(9)", "VARCHAR(20)", 7),
        ("varchar(20)", "timestamp_tz", "VARCHAR(20)", "TIMESTAMP_TZ(9)", 2),
    ],
)
def test_alter_column_rejects_incompatible_type_change(
    cur: snowflake.connector.cursor.SnowflakeCursor,
    src_sql: str,
    dst_sql: str,
    src_fmt: str,
    dst_fmt: str,
    src_code: int,
):
    cur.execute(f"create table t_alter_type (c {src_sql})")
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc_info:
        cur.execute(f"alter table t_alter_type alter column c set data type {dst_sql}")
    assert exc_info.value.errno == 2108
    assert exc_info.value.sqlstate == "22000"
    assert f"cannot change column C from type {src_fmt} to {dst_fmt}" in (exc_info.value.msg or "")

    cur.execute("select c from t_alter_type")
    assert _col_types(cur.description) == [("C", src_code)]
    cur.execute("describe table t_alter_type")
    assert [(r[0], r[1]) for r in cur.fetchall()] == [("C", src_fmt)]


def test_timestamp_s_and_ms_columns(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_ts_prec (ts0 timestamp(0), ts3 timestamp(3))")
    cur.execute(
        "insert into t_ts_prec values (timestamp '1932-04-01 00:00:01.678901', timestamp '1932-04-01 00:00:01.678901')"
    )
    assert cur.execute("select ts0, ts3 from t_ts_prec").fetchall() == [
        (datetime.datetime(1932, 4, 1, 0, 0, 1), datetime.datetime(1932, 4, 1, 0, 0, 1, 678000))
    ]


def test_scaled_timestamp_insert_floors_before_distinct(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute("create table t_ts0_eq (ts timestamp_ntz(0), tz timestamp_tz(0))")
    cur.execute(
        "insert into t_ts0_eq values "
        "(timestamp '2024-01-01 00:00:01.100000', timestamp '2024-01-01 00:00:01.100000'), "
        "(timestamp '2024-01-01 00:00:01.200000', timestamp '2024-01-01 00:00:01.200000')"
    )
    assert cur.execute("select count(distinct ts), count(distinct tz) from t_ts0_eq").fetchall() == [(1, 1)]


def test_scaled_timestamp_update_and_default_floor(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute(
        "create table t_ts0_upd ("
        "ts timestamp_ntz(0), tz timestamp_tz(0) default cast('2024-01-01 00:00:05.9' as timestamp_tz(0)))"
    )
    cur.execute("insert into t_ts0_upd (ts) values (timestamp '2024-01-01 00:00:01.1')")
    cur.execute("update t_ts0_upd set ts = timestamp '2024-01-01 00:00:02.999999', tz = default")
    assert cur.execute(
        "select ts = timestamp '2024-01-01 00:00:02', tz = timestamp '2024-01-01 00:00:05' from t_ts0_upd"
    ).fetchall() == [(True, True)]


@pytest.mark.parametrize(
    "expr",
    [
        "cast('1932-04-01 00:00:01.678901' as timestamp_ntz(0)) = cast('1932-04-01 00:00:01' as timestamp_ntz(0))",
        "cast('1932-04-01 00:00:01.678901 +00:00' as timestamp_tz(0)) "
        "= cast('1932-04-01 00:00:01 +00:00' as timestamp_tz(0))",
    ],
)
def test_scaled_timestamp_cast_floors_pre_1970(cur: snowflake.connector.cursor.SnowflakeCursor, expr: str) -> None:
    assert cur.execute(f"select {expr}").fetchall() == [(True,)]


def test_scaled_timestamp_try_cast_invalid_returns_null(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    assert cur.execute("select try_cast('not-a-ts' as timestamp_ntz(0))").fetchall() == [(None,)]


def test_scaled_timestamp_merge_floors(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_scale_merge (id int, ts timestamp_ntz(0))")
    cur.execute("create table t_scale_merge_src (id int, ts timestamp_ntz(6))")
    cur.execute("insert into t_scale_merge_src values (1, timestamp '2024-01-01 00:00:01.999999')")
    cur.execute(
        "merge into t_scale_merge using t_scale_merge_src on t_scale_merge.id = t_scale_merge_src.id "
        "when not matched then insert values (t_scale_merge_src.id, t_scale_merge_src.ts)"
    )
    assert cur.execute("select id, ts = timestamp '2024-01-01 00:00:01' from t_scale_merge").fetchall() == [(1, True)]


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


def test_scaled_timestamp_insert_with_lateral_dateadd_floors(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute("create table t_ins_lat (d date, d2 date, ts timestamp_ntz(0))")
    cur.execute(
        "insert into t_ins_lat select date '2024-01-15' as d, dateadd('day', 1, d), timestamp '2024-01-01 00:00:01.9'"
    )
    assert cur.execute("select d, d2, ts = timestamp '2024-01-01 00:00:01' from t_ins_lat").fetchall() == [
        (datetime.date(2024, 1, 15), datetime.date(2024, 1, 16), True)
    ]


def test_scaled_timestamp_except_floors(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_exc_dst (ts timestamp_ntz(0))")
    cur.execute(
        "insert into t_exc_dst select timestamp '2024-01-01 00:00:01.9' except select timestamp '2024-01-01 00:00:02.0'"
    )
    assert cur.execute("select ts = timestamp '2024-01-01 00:00:01' from t_exc_dst").fetchall() == [(True,)]


def test_scaled_insert_rejects_column_count_mismatch(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_one_col (ts timestamp_ntz(0))")
    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        cur.execute("insert into t_one_col select timestamp '2024-01-01 00:00:01.9', 1")


def test_datetime_zero_metadata_and_floor(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_dt0 (ts datetime(0))")
    cur.execute("insert into t_dt0 values (timestamp '2024-01-01 00:00:01.9')")
    assert cur.execute("select ts = timestamp '2024-01-01 00:00:01' from t_dt0").fetchall() == [(True,)]
    cur.execute("select ts from t_dt0")
    assert cur.description is not None
    assert cur.description[0].scale == 0


def test_scaled_time_cast_floors_before_equality(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    assert cur.execute(
        "select cast('12:00:00.123456001' as time(6)) = cast('12:00:00.123456' as time(6)), "
        "cast('12:00:00.123456701' as time(8)) = cast('12:00:00.123456702' as time(8))"
    ).fetchall() == [(True, True)]


def test_scaled_time_insert_floors_before_distinct(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_time8_eq (t time(8))")
    cur.execute("insert into t_time8_eq values (time '12:00:00.123456701'), (time '12:00:00.123456702')")
    assert cur.execute("select count(distinct t) from t_time8_eq").fetchall() == [(1,)]


def test_timestamp_high_scale_supports_wide_date_range(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_ts_wide (ts9 timestamp(9), ts7 timestamp_ntz(7))")
    cur.execute(
        "insert into t_ts_wide values (timestamp '9999-12-31 23:59:59.123456', timestamp '0001-01-01 00:00:00')"
    )
    rows = cur.execute("select ts9, ts7 from t_ts_wide").fetchall()
    assert rows == [(datetime.datetime(9999, 12, 31, 23, 59, 59, 123456), datetime.datetime(1, 1, 1, 0, 0, 0))]
    assert type(rows[0][0]) is datetime.datetime
    assert type(rows[0][1]) is datetime.datetime


def test_time_nanosecond_precision(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("alter session set TIME_OUTPUT_FORMAT = 'HH24:MI:SS.FF9'")
    cur.execute("create table t_time_ns (t_default time, t9 time(9))")
    cur.execute("insert into t_time_ns values (time '23:59:59.999999995', time '23:59:59.999999995')")
    assert cur.execute("select cast(t_default as varchar), cast(t9 as varchar) from t_time_ns").fetchall() == [
        ("23:59:59.999999995", "23:59:59.999999995")
    ]


def test_time_output_format_default_and_alter_session(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    assert cur.execute(
        "select cast(time '23:59:59.999999995' as varchar), cast(time_from_parts(25, 0, 0) as varchar)"
    ).fetchall() == [("23:59:59", "01:00:00")]
    cur.execute("alter session set TIME_OUTPUT_FORMAT = 'HH24:MI:SS.FF3'")
    assert cur.execute("select cast(time '23:59:59.999999995' as varchar)").fetchall() == [("23:59:59.999",)]
    cur.execute("alter session set TIME_OUTPUT_FORMAT = 'HH24:MI:SS.FF9'")
    assert cur.execute(
        "select cast(time '23:59:59.999999995' as varchar), cast(time_from_parts(25, 0, 0) as varchar)"
    ).fetchall() == [("23:59:59.999999995", "01:00:00.000000000")]
    cur.execute("alter session unset TIME_OUTPUT_FORMAT")
    assert cur.execute("select cast(time '23:59:59.999999995' as varchar)").fetchall() == [("23:59:59",)]


def test_time_output_format_group_by(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_tof_grp (t time(9))")
    cur.execute("insert into t_tof_grp values (time '12:00:00.1'), (time '12:00:00.2')")
    assert cur.execute("select cast(t as varchar), count(*) from t_tof_grp group by cast(t as varchar)").fetchall() == [
        ("12:00:00", 2)
    ]
    cur.execute("alter session set TIME_OUTPUT_FORMAT = 'HH24:MI:SS.FF9'")
    rows = cur.execute(
        "select cast(t as varchar), count(*) from t_tof_grp group by cast(t as varchar) order by 1"
    ).fetchall()
    assert rows == [("12:00:00.100000000", 1), ("12:00:00.200000000", 1)]


def test_time_output_format_group_by_reused_numeric_bind() -> None:
    with (
        fakesnow.patch(),
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="numeric") as conn,
        conn.cursor() as ncur,
    ):
        ncur.execute("create table t_tof_grp_bind (t time(9))")
        ncur.execute("insert into t_tof_grp_bind values (time '12:00:00.1'), (time '12:00:00.2')")
        assert ncur.execute(
            "select cast(case when :1 = 1 then t else null end as varchar), count(*) "
            "from t_tof_grp_bind group by cast(case when :1 = 1 then t else null end as varchar)",
            [1],
        ).fetchall() == [("12:00:00", 2)]
        ncur.execute("alter session set TIME_OUTPUT_FORMAT = 'HH24:MI:SS.FF9'")
        rows = ncur.execute(
            "select cast(case when :1 = 1 then t else null end as varchar), count(*) "
            "from t_tof_grp_bind group by cast(case when :1 = 1 then t else null end as varchar) order by 1",
            [1],
        ).fetchall()
        assert rows == [("12:00:00.100000000", 1), ("12:00:00.200000000", 1)]


def test_time_output_format_describe_and_execute_name(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_tof_name (t time)")
    sql = "select cast(t as varchar), (cast(t as varchar)), t::varchar, (t::varchar) from t_tof_name"
    described = cur.describe(sql)
    assert described is not None
    cur.execute(sql)
    assert cur.description is not None
    expected = ["CAST(T AS VARCHAR)", "(CAST(T AS VARCHAR))", "T::VARCHAR", "(T::VARCHAR)"]
    assert [c.name for c in described] == expected
    assert [c.name for c in cur.description] == expected


def test_time_output_format_derived_table_generated_name(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_tof_drv (t time(9))")
    cur.execute("insert into t_tof_drv values (time '12:00:00.1'), (time '12:00:00.2')")
    assert cur.execute('select "CAST(T AS VARCHAR)" from (select cast(t as varchar) from t_tof_drv)').fetchall() == [
        ("12:00:00",),
        ("12:00:00",),
    ]


def test_time_output_format_dcolon_cast_does_not_collide_with_cast_label(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute("create table t_tof_dcolon (t time(9), a array)")
    cur.execute("insert into t_tof_dcolon select time '12:00:00.123456789', array_construct(1, 2)")
    assert cur.execute(
        'select "CAST(ARRAY_SIZE(A) AS VARCHAR)", cast(t as varchar) '
        "from (select 'label' as \"CAST(ARRAY_SIZE(A) AS VARCHAR)\", t from t_tof_dcolon) as d1 "
        "cross join (select array_size(a)::varchar from t_tof_dcolon) as d2"
    ).fetchall() == [("label", "12:00:00")]


def test_time_output_format_preserves_window_frame_on_cast(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_tof_win (id int)")
    cur.execute("insert into t_tof_win values (1), (2)")
    assert cur.execute(
        "select cast(last_value(id) over (order by id rows between unbounded preceding and unbounded following) "
        "as varchar) from t_tof_win"
    ).fetchall() == [("2",), ("2",)]


def test_time_output_format_bounded_varchar(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_tof_bnd (t time(9))")
    cur.execute("insert into t_tof_bnd values (time '13:04:05.123')")
    cur.execute("alter session set TIME_OUTPUT_FORMAT = 'HH24:MI'")
    assert cur.execute("select cast(t as varchar(30)) from t_tof_bnd").fetchall() == [("13:04",)]
    assert cur.description is not None
    col = cur.description[0]
    assert (col.name, col.type_code, col.display_size, col.internal_size) == ("CAST(T AS VARCHAR(30))", 2, 30, 30)


def test_date_trunc_label_preserves_snowflake_format_tokens(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    assert cur.execute(
        "select \"DATE_TRUNC('DAY', TO_TIMESTAMP('2026/01/01', 'YYYY/MM/DD'))\" "
        "from (select date_trunc('day', to_timestamp('2026/01/01', 'YYYY/MM/DD')))"
    ).fetchall() == [(datetime.datetime(2026, 1, 1, 0, 0),)]


def test_time_output_format_nested_cast_preserves_projection_name(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute("create table t_tof_nested (t time(9))")
    cur.execute("insert into t_tof_nested values (time '12:00:00.123'), (null)")
    assert cur.execute(
        "select \"COALESCE(CAST(T AS VARCHAR), 'NONE')\" "
        "from (select coalesce(cast(t as varchar), 'none') from t_tof_nested)"
    ).fetchall() == [("12:00:00",), ("none",)]


def test_time_output_format_view_evaluated_at_query_time(_fakesnow: None) -> None:
    with snowflake.connector.connect(database="db1", schema="schema1") as conn1, conn1.cursor() as cur1:
        cur1.execute("create table t_tof_view (t time(9))")
        cur1.execute("insert into t_tof_view values (time '12:00:00.123456789')")
        cur1.execute("create view v_tof_view as select cast(t as varchar) as s from t_tof_view")
        assert cur1.execute("select s from v_tof_view").fetchall() == [("12:00:00",)]
        cur1.execute("alter session set TIME_OUTPUT_FORMAT = 'HH24:MI:SS.FF9'")
        assert cur1.execute("select s from v_tof_view").fetchall() == [("12:00:00.123456789",)]
        with snowflake.connector.connect(database="db1", schema="schema1") as conn2, conn2.cursor() as cur2:
            assert cur2.execute("select s from v_tof_view").fetchall() == [("12:00:00",)]


@pytest.mark.parametrize(
    ("unit", "expected"),
    [
        ("hour", "00:59:59.999999995"),
        ("nanosecond", "23:59:59.999999996"),
    ],
)
def test_time_9_dateadd_preserves_nanoseconds(
    cur: snowflake.connector.cursor.SnowflakeCursor, unit: str, expected: str
) -> None:
    cur.execute("alter session set TIME_OUTPUT_FORMAT = 'HH24:MI:SS.FF9'")
    cur.execute("create table t_time_9_ns (t9 time(9))")
    cur.execute("insert into t_time_9_ns values (time '23:59:59.999999995')")
    assert cur.execute(f"select cast(dateadd('{unit}', 1, t9) as varchar) from t_time_9_ns").fetchall() == [(expected,)]


def test_time_datediff_supports_seconds_and_nanoseconds(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_time_diff (a time, b time(9))")
    cur.execute("insert into t_time_diff values (time '01:00:00.000000001', time '01:00:02.000000009')")
    assert cur.execute("select datediff('second', a, b), datediff('nanosecond', a, b) from t_time_diff").fetchall() == [
        (2, 2_000_000_008)
    ]


def test_time_supports_timeadd(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    assert cur.execute("select timeadd('second', 5, time '12:00:00.000000001')").fetchall() == [
        (datetime.time(12, 0, 5),)
    ]


def test_dateadd_nanosecond_supports_wide_timestamp(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    assert cur.execute(
        "select dateadd('nanosecond', 5000, timestamp '9999-12-31 00:00:00'), "
        "dateadd('nanosecond', 5000, '9999-12-31 00:00:00')"
    ).fetchall() == [(datetime.datetime(9999, 12, 31, 0, 0, 0, 5), datetime.datetime(9999, 12, 31, 0, 0, 0, 5))]


@pytest.mark.xfail(
    strict=True,
    reason="DuckDB TIMESTAMP is microsecond-granular to preserve 0001..9999 range (TIMESTAMP_NS is 1677..2262)",
)
def test_timestamp_sub_microsecond_nanosecond_precision(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    assert cur.execute(
        "select datediff('nanosecond', timestamp '2024-01-01 00:00:00', "
        "dateadd('nanosecond', 1, timestamp '2024-01-01 00:00:00'))"
    ).fetchall() == [(1,)]


def test_dateadd_on_timestamp_lateral_alias(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    assert cur.execute("select '2023-04-02 00:00:00'::timestamp as ts, dateadd('day', 1, ts)").fetchall() == [
        (datetime.datetime(2023, 4, 2, 0, 0), datetime.datetime(2023, 4, 3, 0, 0))
    ]


def test_dateadd_on_date_lateral_alias(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    assert cur.execute("select '2023-04-02'::date as d, dateadd('day', 1, d)").fetchall() == [
        (datetime.date(2023, 4, 2), datetime.date(2023, 4, 3))
    ]


def test_date_trunc_on_timestamp_lateral_alias(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    assert cur.execute("select '2023-04-02 01:02:03'::timestamp as ts, date_trunc('day', ts)").fetchall() == [
        (datetime.datetime(2023, 4, 2, 1, 2, 3), datetime.datetime(2023, 4, 2, 0, 0))
    ]


def test_date_trunc_on_date_lateral_alias(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    assert cur.execute("select '2023-04-02'::date as d, date_trunc('month', d)").fetchall() == [
        (datetime.date(2023, 4, 2), datetime.date(2023, 4, 1))
    ]


def test_temporal_where_prefers_table_column_over_shadowing_alias(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    assert cur.execute(
        "with t as (select timestamp '2023-04-02 00:00:00' as ts) "
        "select timestamp '2023-04-03 00:00:00' as ts from t "
        "where datediff('day', ts, timestamp '2023-04-02 00:00:00') = 0"
    ).fetchall() == [(datetime.datetime(2023, 4, 3, 0, 0),)]


def test_temporal_select_prefers_table_column_over_shadowing_alias(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    assert cur.execute(
        "select date '2024-01-01' as d, datediff('day', d, date '2024-01-10') from (select date '2024-01-05' as d) s"
    ).fetchall() == [(datetime.date(2024, 1, 1), 5)]


def test_temporal_group_by_prefers_table_column_over_shadowing_alias(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    rows = cur.execute(
        "with src as (select date '2024-01-15' as d union all select date '2024-02-15' as d) "
        "select date '2000-01-01' as d, count(*) from src group by date_trunc('month', d)"
    ).fetchall()
    assert rows == [(datetime.date(2000, 1, 1), 1), (datetime.date(2000, 1, 1), 1)]


@pytest.mark.parametrize("inc_sql", ["cast(1.75 as double)", "1.75"])
def test_dateadd_rounds_float_increment(cur: snowflake.connector.cursor.SnowflakeCursor, inc_sql: str) -> None:
    assert cur.execute(
        f"select dateadd('hour', {inc_sql}, ts) from (select timestamp '2024-01-01 00:00:00' as ts)"
    ).fetchall() == [(datetime.datetime(2024, 1, 1, 2, 0),)]


def test_date_trunc_preserves_timestamp_on_parenthesized_alias(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    assert cur.execute("select timestamp '2024-05-09 01:02:03' as ts, date_trunc('day', (ts))").fetchall() == [
        (datetime.datetime(2024, 5, 9, 1, 2, 3), datetime.datetime(2024, 5, 9, 0, 0))
    ]
    assert cur.description is not None
    assert [d.type_code for d in cur.description] == [8, 8]


def test_dateadd_preserves_date_on_parenthesized_alias(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    assert cur.execute("select date '2024-05-09' as d, dateadd('day', 1, (d))").fetchall() == [
        (datetime.date(2024, 5, 9), datetime.date(2024, 5, 10))
    ]
    assert cur.description is not None
    assert [d.type_code for d in cur.description] == [3, 3]


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("select dateadd('day', 1, null)", [(None,)]),
        ("select null as d, dateadd('day', 1, d)", [(None, None)]),
        ("select null::date as d, date_trunc('month', d)", [(None, None)]),
    ],
)
def test_temporal_null_and_lateral_null(
    cur: snowflake.connector.cursor.SnowflakeCursor, query: str, expected: list[tuple[object, ...]]
) -> None:
    assert cur.execute(query).fetchall() == expected


def test_date_trunc_lateral_dateadd_non_date_unit_widens_to_timestamp(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    assert cur.execute(
        "with c as (select date '2024-01-15' as d, dateadd('hour', 12, d) as h) select date_trunc('hour', h) from c"
    ).fetchall() == [(datetime.datetime(2024, 1, 15, 12, 0),)]


def test_describe_query_dispatches_temporal_types(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    described = cur.describe("select date '2024-01-01' as d, date_trunc('month', d), dateadd('day', 1, d)")
    assert described is not None
    assert [d.type_code for d in described] == [3, 3, 3]


def test_create_view_preserves_tz_meta_alongside_time_ns_dateadd(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute("create table t_vmeta (tz timestamp_tz(3), t time(9))")
    cur.execute("create view v_vmeta as select tz, dateadd('nanosecond', 5, t) as t_plus from t_vmeta")
    cur.execute("select tz, t_plus from v_vmeta")
    assert cur.description is not None
    assert cur.description[0].type_code == 7
    assert cur.description[0].scale == 3


def test_time_datediff_with_time_literal(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_tdiff_str (t time(9))")
    cur.execute("insert into t_tdiff_str values (time '01:00:00')")
    assert cur.execute("select datediff('second', t, time '01:00:05') from t_tdiff_str").fetchall() == [(5,)]


def test_datediff_nanosecond_infix_precedence(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    rows = cur.execute(
        "select timestamp '2024-01-01 00:00:00' as t1, "
        "1000000 / datediff('nanosecond', t1, timestamp '2024-01-01 00:00:00.001')"
    ).fetchall()
    assert rows == [(datetime.datetime(2024, 1, 1, 0, 0), 1.0)]


def test_time_ns_datediff_inside_dateadd(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_tns_inc (a time(9), b time(9))")
    cur.execute("insert into t_tns_inc values (time '01:00:00.000000001', time '01:00:00.000000009')")
    assert cur.execute(
        "select dateadd('second', datediff('nanosecond', a, b), timestamp '2024-01-01 00:00:00') from t_tns_inc"
    ).fetchall() == [(datetime.datetime(2024, 1, 1, 0, 0, 8),)]


def test_time_ns_datediff_in_group_by(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_tns_grp (a time(9), b time(9))")
    cur.execute("insert into t_tns_grp values (time '01:00:00.000000001', time '01:00:00.000000009')")
    assert cur.execute(
        "select datediff('nanosecond', a, b), count(*) from t_tns_grp group by datediff('nanosecond', a, b)"
    ).fetchall() == [(8, 1)]


def test_typed_ctas_preserves_lateral_alias(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_ctas_alias (a date, b date) as select date '2024-01-15' as d, date_trunc('month', d)")
    assert cur.execute("select a, b from t_ctas_alias").fetchall() == [
        (datetime.date(2024, 1, 15), datetime.date(2024, 1, 1))
    ]


def test_typed_ctas_star_with_lateral_dateadd(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_ctas_lat_src (x int)")
    cur.execute("insert into t_ctas_lat_src values (7)")
    cur.execute(
        "create table t_ctas_lat_dst (d date, d2 date, x int) as "
        "select date '2024-01-15' as d, dateadd('day', 1, d), * from t_ctas_lat_src"
    )
    assert cur.execute("select d, d2, x from t_ctas_lat_dst").fetchall() == [
        (datetime.date(2024, 1, 15), datetime.date(2024, 1, 16), 7)
    ]


def test_typed_ctas_star_preserves_time_ns(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("alter session set TIME_OUTPUT_FORMAT = 'HH24:MI:SS.FF9'")
    cur.execute("create table t_ctas_tns_src (t time(9))")
    cur.execute("insert into t_ctas_tns_src values (time '01:00:00.000000001')")
    cur.execute(
        "create table t_ctas_tns_dst (out_value varchar) as "
        "select * from (select dateadd('nanosecond', 1, t) from t_ctas_tns_src) q"
    )
    assert cur.execute("select out_value from t_ctas_tns_dst").fetchall() == [("01:00:00.000000002",)]


def test_join_on_rhs_prefers_source_column(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    assert cur.execute("select 0 as k from (select 1 as k) l join (select 1 as key) r on r.key = k").fetchall() == [
        (0,)
    ]


def test_date_trunc_lateral_alias_with_qmark_param() -> None:
    with (
        fakesnow.patch(),
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor() as qcur,
    ):
        assert qcur.execute("select ?::date as d, date_trunc('month', d)", ["2024-05-09"]).fetchall() == [
            (datetime.date(2024, 5, 9), datetime.date(2024, 5, 1))
        ]
        assert qcur.execute("select ? as d, date_trunc('month', d)", [datetime.date(2024, 5, 9)]).fetchall() == [
            (datetime.date(2024, 5, 9), datetime.date(2024, 5, 1))
        ]
        assert qcur.execute(
            "with c as (select ?::int as n) select ? as d, date_trunc('month', d), n from c",
            [42, datetime.date(2024, 5, 9)],
        ).fetchall() == [(datetime.date(2024, 5, 9), datetime.date(2024, 5, 1), 42)]


def test_dateadd_lateral_alias_with_qmark_param() -> None:
    with (
        fakesnow.patch(),
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor() as qcur,
    ):
        assert qcur.execute("select cast(? as date) as d, dateadd('day', 1, d)", ["2024-05-09"]).fetchall() == [
            (datetime.date(2024, 5, 9), datetime.date(2024, 5, 10))
        ]
        assert qcur.execute(
            "select coalesce(cast(? as integer), 0) as n, ? as d, dateadd('day', 1, d)",
            [1, datetime.date(2024, 5, 9)],
        ).fetchall() == [(1, datetime.date(2024, 5, 9), datetime.date(2024, 5, 10))]


def test_dateadd_dollar_quoted_unit(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    assert cur.execute("select dateadd($$day$$, 1, date '2024-01-01')").fetchall() == [(datetime.date(2024, 1, 2),)]


def test_datediff_dollar_quoted_unit(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    assert cur.execute(
        "select datediff($$nanosecond$$, '2024-01-01 00:00:00', '2024-01-01 00:00:00.000005')"
    ).fetchall() == [(5000,)]


def test_dateadd_lateral_alias_distinct_qmark_param_types() -> None:
    with (
        fakesnow.patch(),
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor() as qcur,
    ):
        rows = qcur.execute(
            "select date '2024-01-01' as d, dateadd('day', 1, coalesce(?, d)), dateadd('day', 1, coalesce(?, d))",
            [datetime.date(2024, 5, 9), datetime.datetime(2024, 5, 9, 12, 30, 0)],
        ).fetchall()
        assert rows == [
            (datetime.date(2024, 1, 1), datetime.date(2024, 5, 10), datetime.datetime(2024, 5, 10, 12, 30, 0))
        ]
        assert qcur.description is not None
        assert [d.type_code for d in qcur.description] == [3, 3, 8]


def test_typed_ctas_qualified_star_validates_width(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_ctas_qstar_src (a int, b int)")
    cur.execute("insert into t_ctas_qstar_src values (1, 2)")
    cur.execute("create table t_ctas_qstar_ok (x int, y int) as select s.* from t_ctas_qstar_src s")
    assert cur.execute("select x, y from t_ctas_qstar_ok").fetchall() == [(1, 2)]
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc_info:
        cur.execute("create table t_ctas_qstar_bad (a int) as select s.* from t_ctas_qstar_src s")
    assert exc_info.value.errno == 2026


def test_dateadd_rounds_float_column_increment(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_da_fcol (id int, n float, ts timestamp)")
    cur.execute(
        "insert into t_da_fcol values "
        "(1, -1.75, timestamp '2024-01-01 05:00:00'), "
        "(2, 2.5, timestamp '2024-01-01 05:00:00'), "
        "(3, -2.5, timestamp '2024-01-01 05:00:00'), "
        "(4, null, timestamp '2024-01-01 05:00:00')"
    )
    assert cur.execute("select dateadd('hour', n, ts) from t_da_fcol order by id").fetchall() == [
        (datetime.datetime(2024, 1, 1, 3, 0),),
        (datetime.datetime(2024, 1, 1, 8, 0),),
        (datetime.datetime(2024, 1, 1, 2, 0),),
        (None,),
    ]


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        (
            "with src as (select date '2024-01-15' as d union all select date '2024-02-15' as d) "
            "select date_trunc('month', d) as d, count(*) from src group by date_trunc('month', d) order by 1",
            [(datetime.date(2024, 1, 1), 1), (datetime.date(2024, 2, 1), 1)],
        ),
        (
            "with src as (select date '2024-01-15' as d) "
            "select dateadd('day', 1, d) as d, count(*) from src group by dateadd('day', 1, d)",
            [(datetime.date(2024, 1, 16), 1)],
        ),
        (
            "with src as (select date '2024-01-15' as d) "
            "select dateadd('day', 1, d) as a, date '2000-01-01' as d, count(*) from src "
            "group by dateadd('day', 1, d)",
            [(datetime.date(2024, 1, 16), datetime.date(2000, 1, 1), 1)],
        ),
        (
            "with src as (select date '2024-01-15' as d) "
            "select date_trunc('month', d) as d, count(*) from src "
            "group by date_trunc('month', d) order by date_trunc('month', d)",
            [(datetime.date(2024, 1, 1), 1)],
        ),
        (
            "with src as (select date '2024-01-15' as d) "
            "select dateadd('day', 1, d) as d, count(*) from src "
            "group by dateadd('day', 1, d) having dateadd('day', 1, d) >= date '2024-01-01'",
            [(datetime.date(2024, 1, 16), 1)],
        ),
    ],
)
def test_temporal_group_by_matches_self_and_later_aliases(
    cur: snowflake.connector.cursor.SnowflakeCursor, query: str, expected: list[tuple[object, ...]]
) -> None:
    assert cur.execute(query).fetchall() == expected


@pytest.mark.parametrize(
    ("query", "expected_probes"),
    [
        ("select date_trunc('month', d) as d from t_probe_gate", 0),
        ("select date_trunc('month', d) as a, 1 as d from t_probe_gate", 0),
        ("select 1 as d from (select date_trunc('month', d) from t_probe_gate)", 0),
        ("select date '2024-01-01' as d, date_trunc('month', d)", 1),
    ],
)
def test_non_lateral_select_alias_avoids_plan_probe(
    cur: snowflake.connector.cursor.SnowflakeCursor,
    monkeypatch: pytest.MonkeyPatch,
    query: str,
    expected_probes: int,
) -> None:
    import fakesnow.plan_types as plan_types

    cur.execute("create table t_probe_gate (d date)")
    cur.execute("insert into t_probe_gate values (date '2024-01-15')")
    probes = 0
    orig = plan_types.serialize_plan

    def spy(*args: Any, **kwargs: Any) -> Any:  # noqa: ANN401
        nonlocal probes
        probes += 1
        return orig(*args, **kwargs)

    monkeypatch.setattr(plan_types, "serialize_plan", spy)
    cur.execute(query).fetchall()
    assert probes == expected_probes


def test_scaled_insert_with_qmark_cte_floors() -> None:
    with (
        fakesnow.patch(),
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor() as qcur,
    ):
        qcur.execute("create table t_qcte (id int, ts timestamp_ntz(0))")
        qcur.execute(
            "insert into t_qcte with src as (select 1 as id, ?::timestamp_ntz as ts) select id, ts from src",
            ["2024-01-01 00:00:01.999999"],
        )
        assert qcur.execute("select id, ts from t_qcte order by id").fetchall() == [
            (1, datetime.datetime(2024, 1, 1, 0, 0, 1)),
        ]


def test_dateadd_nanosecond_rounds_decimal_and_preserves_bigint64(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute("alter session set TIME_OUTPUT_FORMAT = 'HH24:MI:SS.FF9'")
    cur.execute("create table t_ns_dec (n decimal(10, 2), big bigint, t time(9), ts timestamp)")
    cur.execute(
        "insert into t_ns_dec values (1.75, 9007199254740993, time '00:00:00', timestamp '2024-01-01 00:00:00')"
    )
    assert cur.execute(
        "select cast(dateadd('nanosecond', n, t) as varchar), "
        "t as t_lat, cast(dateadd('nanosecond', n, t_lat) as varchar), "
        "cast(dateadd('nanosecond', big, t) as varchar), "
        "cast(dateadd('nanosecond', '9007199254740993', t) as varchar), "
        "dateadd('nanosecond', cast(1999.6 as decimal(10, 2)), ts) from t_ns_dec"
    ).fetchall() == [
        (
            "00:00:00.000000002",
            datetime.time(0, 0, 0),
            "00:00:00.000000002",
            "05:59:59.254740993",
            "05:59:59.254740993",
            datetime.datetime(2024, 1, 1, 0, 0, 0, 2),
        )
    ]


def test_datediff_qmark_order_with_nested_lateral_dateadd() -> None:
    with (
        fakesnow.patch(),
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor() as qcur,
    ):
        rows = qcur.execute(
            "select '__FS_PH_99__' as s, date '2024-01-01' as d, "
            "datediff('day', dateadd('day', 1, coalesce(?, d)) + 1, ?)",
            [datetime.date(2024, 5, 9), datetime.datetime(2024, 5, 15, 12, 0, 0)],
        ).fetchall()
        assert rows == [("__FS_PH_99__", datetime.date(2024, 1, 1), 4)]


def test_sentinel_probe_works_with_window_and_qualify(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_win_s (id int)")
    cur.execute("insert into t_win_s values (1)")
    assert cur.execute(
        "select date '2024-01-01' as d, dateadd('day', 1, d) as d2 from t_win_s "
        "qualify row_number() over (order by d2) = 1"
    ).fetchall() == [(datetime.date(2024, 1, 1), datetime.date(2024, 1, 2))]
    cur.execute(
        "select max('2024-01-01 00:00:00'::timestamp_tz(3)) over (order by '2024-01-01 00:00:00'::timestamp_tz(3))"
    )
    assert cur.description is not None
    assert (cur.description[0].type_code, cur.description[0].scale) == (7, 3)


def test_join_on_unary_not_alias_parenthesized(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    assert cur.execute(
        "select not l.a as f from (select true as a union all select null) l join (select 1 as x) r on f is null"
    ).fetchall() == [(None,)]


def test_db_path_reopen_preserves_temporal_scale(tmp_path: Path) -> None:
    db_dir = tmp_path / "persisted"
    db_dir.mkdir()
    with fakesnow.patch(db_path=db_dir), snowflake.connector.connect(database="db1", schema="schema1") as conn:
        cur = conn.cursor()
        cur.execute("create table t_persist (id int, ts timestamp_ntz(0), tm time(3), tz timestamp_tz, s varchar(10))")

    with fakesnow.patch(db_path=db_dir), snowflake.connector.connect(database="db1", schema="schema1") as conn:
        cur = conn.cursor()
        desc = {r[0]: r[1] for r in cur.execute("describe table t_persist").fetchall()}
        assert desc == {
            "ID": "NUMBER(38,0)",
            "TS": "TIMESTAMP_NTZ(0)",
            "TM": "TIME(3)",
            "TZ": "TIMESTAMP_TZ(9)",
            "S": "VARCHAR(10)",
        }

        cur.execute(
            "insert into t_persist values "
            "(1, timestamp '2024-01-01 00:00:02.1', time '01:02:04.123456', "
            " '2024-01-01 00:00:00 +00:00'::timestamp_tz, 'a'), "
            "(2, timestamp '2024-01-01 00:00:02.9', time '01:02:04.123999', "
            " '2024-01-01 00:00:00 +00:00'::timestamp_tz, 'b')"
        )
        assert cur.execute("select count(distinct ts), count(distinct tm) from t_persist").fetchall() == [(1, 1)]
        cur.execute("select ts, tm, tz from t_persist")
        assert cur.description is not None
        assert [(d.type_code, d.scale) for d in cur.description] == [(8, 0), (12, 3), (7, 9)]
        cur.execute("create view v_persist as select ts, tz, s from t_persist")
        assert [r[1] for r in cur.execute("describe view v_persist").fetchall()] == [
            "TIMESTAMP_NTZ(0)",
            "TIMESTAMP_TZ(9)",
            "VARCHAR(10)",
        ]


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


def test_scaled_temporal_create_default_floors(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("alter session set TIME_OUTPUT_FORMAT = 'HH24:MI:SS.FF9'")
    cur.execute(
        "create table t_sdef_create ("
        "id int, "
        "ts timestamp_ntz(0) default cast('2024-01-01 00:00:01.999' as timestamp_ntz(0)), "
        "tm time(3) default cast('01:02:03.999999' as time(3)))"
    )
    cur.execute("insert into t_sdef_create(id) values (1)")
    assert cur.execute("select ts, cast(tm as varchar) from t_sdef_create").fetchall() == [
        (datetime.datetime(2024, 1, 1, 0, 0, 1), "01:02:03.999000000")
    ]


@pytest.mark.parametrize(
    "query",
    [
        "select dateadd('day', 1, time '12:00:00')",
        "select time '12:00:00' as t, dateadd('day', 1, t)",
        "select datediff('day', time '12:00:00', time '13:00:00')",
        "select time '12:00:00' as t, datediff('day', t, time '13:00:00')",
        "select time '12:00:00' as t, datediff('hour', t, timestamp '2024-01-01 00:00:00')",
    ],
)
def test_time_arithmetic_rejects_invalid_units_and_types(
    cur: snowflake.connector.cursor.SnowflakeCursor, query: str
) -> None:
    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        cur.execute(query)


def test_lateral_datediff_time_with_null_returns_null(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    assert cur.execute(
        "select time '12:00:00' as t, datediff('hour', t, null), datediff('nanosecond', t, null)"
    ).fetchall() == [(datetime.time(12, 0), None, None)]


def test_lateral_alias_mixed_positional_and_non_temporal_binds() -> None:
    with (
        fakesnow.patch(),
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor() as qcur,
    ):
        assert qcur.execute(
            "select :1 as a, :1 as b, ? as c",
            [1],
        ).fetchall() == [(1, 1, 1)]
        assert qcur.execute(
            "select :2 as a, :2 as b, ? as c, dateadd('day', 1, c)",
            [datetime.date(2024, 1, 1), 1],
        ).fetchall() == [(1, 1, datetime.date(2024, 1, 1), datetime.date(2024, 1, 2))]
        assert qcur.execute(
            "select ? as s, dateadd('day', 1, s)",
            ["2024-05-09"],
        ).fetchall() == [("2024-05-09", datetime.datetime(2024, 5, 10, 0, 0))]
        assert qcur.description is not None
        assert [(col.type_code, col.scale) for col in qcur.description] == [(2, None), (8, 9)]
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc:
            qcur.execute("select ? as s, dateadd('day', 1, s)", ["not-a-date"])
        assert exc.value.errno == 100035
        assert exc.value.sqlstate == "22007"


def test_time_from_parts_preserves_nanoseconds(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("alter session set TIME_OUTPUT_FORMAT = 'HH24:MI:SS.FF9'")
    assert cur.execute(
        "select "
        "cast(time_from_parts(12, 30, 45, 123456789) as varchar), "
        "cast(timeadd('nanosecond', 1, time_from_parts(12, 0, 0)) as varchar), "
        "time_from_parts(12, 0, 0) as t, "
        "cast(timeadd('nanosecond', 1, t) as varchar), "
        "cast(time_from_parts(25, 0, 0) as varchar), "
        "cast(time_from_parts(-1, 0, 0) as varchar), "
        "cast(time_from_parts(0, 0, 0, -1) as varchar), "
        "time_from_parts(null, 0, 0)"
    ).fetchall() == [
        (
            "12:30:45.123456789",
            "12:00:00.000000001",
            datetime.time(12, 0),
            "12:00:00.000000001",
            "01:00:00.000000000",
            "23:00:00.000000000",
            "23:59:59.999999999",
            None,
        )
    ]


def test_current_time_preserves_nanoseconds(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    row = cur.execute(
        "select datediff('nanosecond', current_time(), timeadd('nanosecond', 1, current_time())), "
        "current_time() as ct, datediff('nanosecond', ct, timeadd('nanosecond', 1, ct))"
    ).fetchone()
    assert row is not None and (row[0], row[2]) == (1, 1)


def test_dateadd_quarter_preserves_date_type(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_qtr (d date)")
    cur.execute("insert into t_qtr values (date '2024-01-10')")
    rows = cur.execute(
        "select dateadd('quarter', 1, d), d as d_lat, dateadd('quarter', 1, d_lat) from t_qtr"
    ).fetchall()
    assert rows == [(datetime.date(2024, 4, 10), datetime.date(2024, 1, 10), datetime.date(2024, 4, 10))]
    assert cur.description is not None
    assert [cur.description[0].type_code, cur.description[2].type_code] == [3, 3]


def test_temporal_week_unit_alias(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_wk (d date, ts timestamp_ntz)")
    cur.execute("insert into t_wk values (date '2024-01-10', timestamp '2024-01-10 12:30:00')")
    rows = cur.execute(
        "select dateadd('weeks', 1, d), d as d_lat, dateadd('weeks', 1, d_lat), "
        "datediff('weeks', d, date '2024-01-24'), date_trunc('weeks', ts) from t_wk"
    ).fetchall()
    assert rows == [
        (
            datetime.date(2024, 1, 17),
            datetime.date(2024, 1, 10),
            datetime.date(2024, 1, 17),
            2,
            datetime.datetime(2024, 1, 8, 0, 0),
        )
    ]
    assert cur.description is not None
    assert [cur.description[0].type_code, cur.description[2].type_code] == [3, 3]


@pytest.mark.parametrize(
    "sql",
    [
        "select dateadd('wks', 1, date '2024-01-10')",
        "select datediff('wks', date '2024-01-10', date '2024-01-24')",
        "select date_trunc('wks', date '2024-01-10')",
    ],
)
def test_temporal_wks_unit_rejected(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str) -> None:
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc:
        cur.execute(sql)
    assert exc.value.errno == 2151
    assert exc.value.sqlstate == "22023"


def test_date_trunc_invalid_unit_on_null_returns_null(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    assert cur.execute("select date_trunc('wks', null)").fetchall() == [(None,)]
    assert cur.description is not None
    assert cur.description[0].type_code == 2


def test_view_group_by_cast_preserves_varchar_length(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_gb_v (a varchar)")
    cur.execute(
        "create view v_gb_v as "
        "select cast(a as varchar(10)) as k, count(*) as n from t_gb_v group by cast(a as varchar(10))"
    )
    assert cur.execute("describe view v_gb_v").fetchall()[0][1] == "VARCHAR(10)"


def test_scaled_insert_recursive_cte_floors(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_cte_rec (id int, ts timestamp_ntz(0))")
    cur.execute(
        "insert into t_cte_rec "
        "with recursive r as ("
        "  select 1 as id, timestamp '2024-01-01 00:00:01.999' as ts "
        "  union all "
        "  select id + 1, timestamp '2024-01-01 00:00:02.999' from r where id < 3"
        ") "
        "select id, ts from r"
    )
    assert cur.execute("select id, ts from t_cte_rec order by id").fetchall() == [
        (1, datetime.datetime(2024, 1, 1, 0, 0, 1)),
        (2, datetime.datetime(2024, 1, 1, 0, 0, 2)),
        (3, datetime.datetime(2024, 1, 1, 0, 0, 2)),
    ]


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


def test_default_precision_temporal_and_plain_view_skip_plan_probe(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import fakesnow.plan_types as plan_types

    probes = 0
    orig = plan_types.serialize_plan

    def spy(*args: Any, **kwargs: Any) -> Any:  # noqa: ANN401
        nonlocal probes
        probes += 1
        return orig(*args, **kwargs)

    with (
        fakesnow.patch(),
        snowflake.connector.connect(database="db1", schema="schema1") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("create table t_plain (id int, ts timestamp_ntz, tm time)")
        cur.execute("insert into t_plain values (1, timestamp '2024-01-01 00:00:01.5', time '12:34:56.789')")
        monkeypatch.setattr(plan_types, "serialize_plan", spy)
        cur.execute("select ts, tm from t_plain").fetchall()
        cur.execute("create view v_plain as select id, ts from t_plain")
        cur.execute("create table t_ctas_plain as select id, ts from t_plain")
        assert probes == 0

        # Non-scaled overrides (VARCHAR(10), unscaled TIMESTAMP_TZ) and dropped scaled temp tables
        # must not force plan probes for default-precision TIMESTAMP_NTZ / TIME queries.
        cur.execute("create table t_other (s varchar(10), tz timestamp_tz)")
        cur.execute("create temporary table t_tmp_scaled (ts timestamp_ntz(0))")
        cur.execute("drop table t_tmp_scaled")
        cur.execute("select ts, tm from t_plain").fetchall()
        assert probes == 0


def test_scaled_dml_and_select_visible_across_sessions() -> None:
    with (
        fakesnow.patch(),
        snowflake.connector.connect(database="db1", schema="schema1") as conn1,
        snowflake.connector.connect(database="db1", schema="schema1") as conn2,
        conn1.cursor() as cur1,
        conn2.cursor() as cur2,
    ):
        cur1.execute("create table t_ms (ts timestamp_ntz(0), tz timestamp_tz)")
        cur2.execute(
            "insert into t_ms values "
            "(timestamp '2024-01-01 00:00:01.1', '2024-01-01 00:00:00 +00:00'::timestamp_tz), "
            "(timestamp '2024-01-01 00:00:01.9', '2024-01-01 00:00:00 +00:00'::timestamp_tz)"
        )
        assert cur2.execute("select count(distinct ts) from t_ms").fetchall() == [(1,)]
        cur2.execute("select ts, tz from t_ms")
        assert cur2.description is not None
        assert [(d.type_code, d.scale) for d in cur2.description] == [(8, 0), (7, 9)]


def test_alter_table_rename_preserves_scaled_dml_and_tz_select(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute("create table t_ren_src (ts timestamp_ntz(0), tz timestamp_tz)")
    cur.execute("alter table t_ren_src rename to t_ren_dst")
    cur.execute(
        "insert into t_ren_dst values "
        "(timestamp '2024-01-01 00:00:02.1', '2024-01-01 00:00:00 +00:00'::timestamp_tz), "
        "(timestamp '2024-01-01 00:00:02.9', '2024-01-01 00:00:00 +00:00'::timestamp_tz)"
    )
    assert cur.execute("select count(distinct ts) from t_ren_dst").fetchall() == [(1,)]
    cur.execute("select ts, tz from t_ren_dst")
    assert cur.description is not None
    assert [(d.type_code, d.scale) for d in cur.description] == [(8, 0), (7, 9)]


def test_dateadd_varchar_column_and_qmark_numeric_string_rounds() -> None:
    with (
        fakesnow.patch(),
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("create table t_inc_str (v varchar)")
        cur.execute("insert into t_inc_str values ('1.75'), ('-1.5')")
        assert cur.execute("select dateadd('day', v, date '2024-01-01') from t_inc_str").fetchall() == [
            (datetime.date(2024, 1, 3),),
            (datetime.date(2023, 12, 30),),
        ]
        assert cur.execute("select dateadd('day', ?, date '2024-01-01')", ["1.75"]).fetchall() == [
            (datetime.date(2024, 1, 3),)
        ]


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


@pytest.mark.parametrize(
    ("sql", "expected_errno"),
    [
        ("create table t_bad_scale (tm time(30))", 1815),
        ("create table t_bad_scale (ts timestamp_ntz(10))", 1813),
        ("select cast('12:00:00' as time(30))", 1815),
        ("select cast('2024-01-01' as timestamp_ntz(10))", 1813),
    ],
)
def test_temporal_scale_above_nine_rejected(
    cur: snowflake.connector.cursor.SnowflakeCursor, sql: str, expected_errno: int
) -> None:
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc:
        cur.execute(sql)
    assert exc.value.errno == expected_errno


def test_time_nanosecond_dateadd_wraps_large_int64(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("alter session set TIME_OUTPUT_FORMAT = 'HH24:MI:SS.FF9'")
    assert cur.execute(
        "select cast(dateadd('nanosecond', 9223372036854775807, time '01:00:00') as varchar), "
        "time '01:00:00' as t, cast(dateadd('nanosecond', 9223372036854775807, t) as varchar)"
    ).fetchall() == [("00:47:16.854775807", datetime.time(1, 0), "00:47:16.854775807")]


def test_db_path_reopen_preserves_unscaled_timestamp_tz_only(tmp_path: Path) -> None:
    db_dir = tmp_path / "tz_only"
    db_dir.mkdir()
    with (
        fakesnow.patch(db_path=db_dir),
        snowflake.connector.connect(database="db1", schema="schema1") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("create table t_tz_only (tz timestamp_tz)")
        cur.execute("insert into t_tz_only values ('2024-01-01 00:00:00 +00:00'::timestamp_tz)")

    with (
        fakesnow.patch(db_path=db_dir),
        snowflake.connector.connect(database="db1", schema="schema1") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("select tz from t_tz_only")
        assert cur.description is not None
        assert (cur.description[0].type_code, cur.description[0].scale) == (7, 9)


def test_scaled_temp_table_dml_floors_and_reports_scale(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute("create temporary table t_tmp_floor (ts timestamp_ntz(0))")
    cur.execute(
        "insert into t_tmp_floor values (timestamp '2024-01-01 00:00:01.1'), (timestamp '2024-01-01 00:00:01.9')"
    )
    assert cur.execute("select count(distinct ts) from t_tmp_floor").fetchall() == [(1,)]
    cur.execute("select ts from t_tmp_floor")
    assert cur.description is not None
    assert (cur.description[0].type_code, cur.description[0].scale) == (8, 0)
