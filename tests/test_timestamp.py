# pyright: reportOptionalMemberAccess=false

import datetime

import pytest
import snowflake.connector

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
        ("America/Chicago", "2024-01-15 15:00:00 +00:00", "2024-01-15T09:00:00-06:00"),
        ("America/Chicago", "2024-07-15 15:00:00 +00:00", "2024-07-15T10:00:00-05:00"),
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
