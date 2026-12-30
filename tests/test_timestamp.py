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
        "insert into t_ts_prec values (timestamp '1932-04-01 00:00:01.123456', timestamp '1932-04-01 00:00:01.123456')"
    )
    assert cur.execute("select ts0, ts3 from t_ts_prec").fetchall() == [
        (datetime.datetime(1932, 4, 1, 0, 0, 1), datetime.datetime(1932, 4, 1, 0, 0, 1, 123000))
    ]


def test_timestamp_high_scale_supports_wide_date_range(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_ts_wide (ts9 timestamp(9), ts7 timestamp_ntz(7))")
    cur.execute(
        "insert into t_ts_wide values (timestamp '9999-12-31 23:59:59.123456', timestamp '0001-01-01 00:00:00')"
    )
    rows = cur.execute("select ts9, ts7 from t_ts_wide").fetchall()
    assert rows == [(datetime.datetime(9999, 12, 31, 23, 59, 59, 123456), datetime.datetime(1, 1, 1, 0, 0, 0))]
    assert type(rows[0][0]) is datetime.datetime
    assert type(rows[0][1]) is datetime.datetime


def test_time_9_supports_dateadd(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_time_9 (t9 time(9))")
    cur.execute("insert into t_time_9 values (time '22:30:00')")
    assert cur.execute("select dateadd('hour', 1, t9) from t_time_9").fetchall() == [(datetime.time(23, 30, 0),)]


def test_union_varchar_exceeding_default_length_preserves_width(
    cur: snowflake.connector.cursor.SnowflakeCursor,
) -> None:
    cur.execute("create table t_big_v (a varchar(33554432), b varchar)")
    cur.execute("create view v_big_v as select a from t_big_v union all select b from t_big_v")
    assert cur.execute("describe view v_big_v").fetchall()[0][1] == "VARCHAR(33554432)"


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


def test_drop_if_exists_missing_database_no_error(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("drop schema if exists missing_db.s_none")
    cur.execute("drop table if exists missing_db.s_none.t_none")


def test_view_group_by_cast_preserves_varchar_length(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create table t_gb_v (a varchar)")
    cur.execute(
        "create view v_gb_v as "
        "select cast(a as varchar(10)) as k, count(*) as n from t_gb_v group by cast(a as varchar(10))"
    )
    assert cur.execute("describe view v_gb_v").fetchall()[0][1] == "VARCHAR(10)"


def test_create_database_refreshes_columns_ext_view() -> None:
    import fakesnow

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
    "sql",
    [
        "create table t_bad_scale (tm time(30))",
        "create table t_bad_scale (ts timestamp_ntz(10))",
    ],
)
def test_temporal_scale_above_nine_rejected(cur: snowflake.connector.cursor.SnowflakeCursor, sql: str) -> None:
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc:
        cur.execute(sql)
    assert exc.value.errno == 1815
