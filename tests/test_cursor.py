from __future__ import annotations

import time
from collections.abc import Iterator
from decimal import Decimal

import pandas as pd
import pytest
import snowflake.connector
import snowflake.connector.cursor
from dirty_equals import IsUUID
from pandas.testing import assert_frame_equal
from snowflake.connector.constants import QueryStatus


@pytest.fixture
def qcur(_fakesnow: None) -> Iterator[snowflake.connector.cursor.SnowflakeCursor]:
    with (
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor() as cur,
    ):
        yield cur


def test_binding_pyformat(conn: snowflake.connector.SnowflakeConnection):
    # check pyformat is the default paramstyle
    assert snowflake.connector.paramstyle == "pyformat"
    with conn.cursor() as cur:
        cur.execute("create table customers (ID int, FIRST_NAME varchar, ACTIVE boolean)")
        cur.execute("insert into customers values (%s, %s, %s)", (1, "Jenny", True))
        cur.execute(
            "insert into customers values (%(id)s, %(name)s, %(active)s)", {"id": 2, "name": "Jasper", "active": False}
        )
        cur.execute("select * from customers")
        assert cur.fetchall() == [(1, "Jenny", True), (2, "Jasper", False)]


def test_binding_qmark(_fakesnow: None):
    snowflake.connector.paramstyle = "qmark"  # ty: ignore[invalid-assignment]

    with snowflake.connector.connect(database="db1", schema="schema1") as conn, conn.cursor() as cur:
        cur.execute("create table customers (ID int, FIRST_NAME varchar, ACTIVE boolean)")
        cur.execute("insert into identifier(?) values (?, ?, ?)", ("CUSTOMERS", 1, "Jenny", True))
        cur.execute("select * from customers")
        assert cur.fetchall() == [(1, "Jenny", True)]

        # this has no effect after connection created, so qmark style still works
        snowflake.connector.paramstyle = "pyformat"
        cur.execute("select * from customers where id = ?", (1,))


def test_binding_qmark_adjacent_cast(qcur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    qcur.execute("select ?::number(10,2)", (Decimal("12.50"),))
    assert qcur.fetchone() == (Decimal("12.50"),)


@pytest.mark.parametrize(
    ("sql", "params"),
    [
        ("select ?", ()),
        ("select ?, ?", ("x",)),
    ],
)
def test_binding_qmark_missing_reports_compilation_error(
    qcur: snowflake.connector.cursor.SnowflakeCursor, sql: str, params: tuple[str, ...]
) -> None:
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as error:
        qcur.execute(sql, params)
    assert error.value.errno == 2049
    assert error.value.sqlstate == "42601"
    assert error.value.raw_msg


def test_binding_conn_kwarg(_fakesnow: None):
    assert snowflake.connector.paramstyle == "pyformat"

    with (
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("create table customers (ID int, FIRST_NAME varchar, ACTIVE boolean)")
        cur.execute("insert into customers values (?, ?, ?)", (1, "Jenny", True))
        cur.execute("select * from customers")
        assert cur.fetchall() == [(1, "Jenny", True)]


def test_executemany(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create table customers (ID int, FIRST_NAME varchar, LAST_NAME varchar)")

    customers = [(1, "Jenny", "P"), (2, "Jasper", "M")]
    cur.executemany("insert into customers (id, first_name, last_name) values (%s,%s,%s)", customers)

    cur.execute("select id, first_name, last_name from customers")
    assert cur.fetchall() == customers


def test_executemany_qmark_large_int_falls_back(qcur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    qcur.execute("create temporary table big_int (v varchar)")
    qcur.executemany("insert into big_int values (?)", [(10**30,), (1,)])

    qcur.execute("select v from big_int")
    assert qcur.fetchall() == [("1000000000000000000000000000000",), ("1",)]


def test_executemany_qmark_accepts_generator(qcur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    qcur.execute("create temporary table gen_rows (id int)")
    qcur.executemany("insert into gen_rows values (?)", ((i,) for i in range(3)))

    qcur.execute("select id from gen_rows order by id")
    assert qcur.fetchall() == [(0,), (1,), (2,)]


def test_executemany_qmark_qualified_table_without_current_database(_fakesnow: None) -> None:
    with (
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as setup_conn,
        setup_conn.cursor() as setup_cur,
    ):
        setup_cur.execute("create table qualified_batch (id int)")

    with (
        snowflake.connector.connect(paramstyle="qmark") as conn,
        conn.cursor() as cur,
    ):
        cur.executemany("insert into db1.schema1.qualified_batch values (?)", [(1,), (2,)])
        cur.execute("select id from db1.schema1.qualified_batch order by id")
        assert cur.fetchall() == [(1,), (2,)]


def test_executemany_reports_total_rowcount(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create temporary table batch_counts (id int)")
    cur.executemany("insert into batch_counts values (%s)", [(1,), (2,), (3,)])

    assert cur.rowcount == 3


def test_result_scan_of_executemany_returns_aggregate_count(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create temporary table batch_scan (id int)")
    cur.executemany("insert into batch_scan values (%s)", [(1,), (2,), (3,)])
    sfqid = cur.sfqid
    assert sfqid

    cur.execute(f"select * from table(result_scan('{sfqid}'))")
    assert cur.fetchall() == [(3,)]


def test_executemany_update_reports_total_rowcount(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create temporary table batch_update (id int)")
    cur.execute("insert into batch_update values (1), (2)")
    cur.executemany("update batch_update set id = id + 10 where id = %s", [(1,), (2,)])

    assert cur.rowcount == 2


def test_result_scan_of_executemany_update_returns_last_result(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("create temporary table batch_update (id int)")
    cur.execute("insert into batch_update values (1), (2)")
    cur.executemany("update batch_update set id = id + 10 where id = %s", [(1,), (2,)])
    sfqid = cur.sfqid
    assert sfqid

    cur.execute(f"select * from table(result_scan('{sfqid}'))")
    assert cur.fetchall() == [(1, 0)]


def test_result_scan_describe_plain_star_with_alias(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("select 1 as a, 2 as b")
    sfqid = cur.sfqid
    assert sfqid

    desc = cur.describe(f"select * from table(result_scan('{sfqid}')) as r")
    assert desc is not None
    assert [c.name for c in desc] == ["A", "B"]


@pytest.mark.xfail(
    raises=snowflake.connector.errors.ProgrammingError,
    reason="Non-plain RESULT_SCAN queries are not supported yet",
)
@pytest.mark.parametrize(
    ("template", "expected_cols"),
    [
        ("select a as renamed from table(result_scan('{sfqid}'))", ["RENAMED"]),
        ("select * exclude (b) from table(result_scan('{sfqid}'))", ["A"]),
    ],
)
def test_result_scan_describe_non_plain_queries(
    cur: snowflake.connector.cursor.SnowflakeCursor, template: str, expected_cols: list[str]
) -> None:
    cur.execute("select 1 as a, 2 as b")
    sfqid = cur.sfqid
    assert sfqid

    desc = cur.describe(template.format(sfqid=sfqid))
    assert desc is not None
    assert [c.name for c in desc] == expected_cols


@pytest.mark.xfail(
    raises=snowflake.connector.errors.ProgrammingError,
    reason="Non-plain RESULT_SCAN queries are not supported yet",
)
def test_result_scan_execute_where(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("select 1 as a, 2 as b")
    sfqid = cur.sfqid
    assert sfqid

    cur.execute(f"select * from table(result_scan('{sfqid}')) where a = 999")
    assert cur.fetchall() == []


def test_execute_string(conn: snowflake.connector.SnowflakeConnection):
    *_, cur = conn.execute_string(
        """
        create table customers (ID int, FIRST_NAME varchar, LAST_NAME varchar);
        -- test comments are ignored
        select count(*) customers
        """
    )
    assert cur.fetchall() == [(1,)]


def test_fetchall(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        # no result set
        with pytest.raises(TypeError) as _:
            cur.fetchall()

        cur.execute("create table customers (ID int, FIRST_NAME varchar, LAST_NAME varchar)")
        cur.execute("insert into customers values (1, 'Jenny', 'P')")
        cur.execute("insert into customers values (2, 'Jasper', 'M')")
        cur.execute("select id, first_name, last_name from customers")

        assert cur.fetchall() == [(1, "Jenny", "P"), (2, "Jasper", "M")]
        assert cur.fetchall() == []

    with conn.cursor(snowflake.connector.cursor.DictCursor) as cur:
        cur.execute("select id, first_name, last_name from customers")

        assert cur.fetchall() == [
            {"ID": 1, "FIRST_NAME": "Jenny", "LAST_NAME": "P"},
            {"ID": 2, "FIRST_NAME": "Jasper", "LAST_NAME": "M"},
        ]
        assert cur.fetchall() == []


def test_fetch_duplicate_column_names(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select 1 as a, 2 as a")
    assert cur.fetchall() == [(1, 2)]


def test_fetchall_duplicate_column_names_dict(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("select 1 as a, 2 as a")
    assert dcur.fetchall() == [{"A": 2}]


def test_fetchone(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute("create table customers (ID int, FIRST_NAME varchar, LAST_NAME varchar)")
        cur.execute("insert into customers values (1, 'Jenny', 'P')")
        cur.execute("insert into customers values (2, 'Jasper', 'M')")
        cur.execute("select id, first_name, last_name from customers")

        assert cur.fetchone() == (1, "Jenny", "P")
        assert cur.fetchone() == (2, "Jasper", "M")
        assert cur.fetchone() is None

    with conn.cursor(snowflake.connector.cursor.DictCursor) as cur:
        cur.execute("select id, first_name, last_name from customers")

        assert cur.fetchone() == {"ID": 1, "FIRST_NAME": "Jenny", "LAST_NAME": "P"}
        assert cur.fetchone() == {"ID": 2, "FIRST_NAME": "Jasper", "LAST_NAME": "M"}
        assert cur.fetchone() is None


def test_fetchmany(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        # no result set
        with pytest.raises(TypeError) as _:
            cur.fetchmany()

        cur.execute("create table customers (ID int, FIRST_NAME varchar, LAST_NAME varchar)")
        cur.execute("insert into customers values (1, 'Jenny', 'P')")
        cur.execute("insert into customers values (2, 'Jasper', 'M')")
        cur.execute("insert into customers values (3, 'Jeremy', 'K')")
        cur.execute("select id, first_name, last_name from customers")

        # mimic jupysql fetchmany behaviour
        assert cur.fetchmany(2) == [(1, "Jenny", "P"), (2, "Jasper", "M")]
        assert cur.fetchmany(5) == [(3, "Jeremy", "K")]
        assert cur.fetchmany(5) == []

    with conn.cursor(snowflake.connector.cursor.DictCursor) as cur:
        cur.execute("select id, first_name, last_name from customers")
        assert cur.fetchmany(2) == [
            {"ID": 1, "FIRST_NAME": "Jenny", "LAST_NAME": "P"},
            {"ID": 2, "FIRST_NAME": "Jasper", "LAST_NAME": "M"},
        ]
        assert cur.fetchmany(5) == [
            {"ID": 3, "FIRST_NAME": "Jeremy", "LAST_NAME": "K"},
        ]
        assert cur.fetchmany(5) == []


def test_fetch_pandas_all(cur: snowflake.connector.cursor.SnowflakeCursor):
    # no result set
    with pytest.raises(snowflake.connector.NotSupportedError) as _:
        cur.fetch_pandas_all()

    cur.execute("create table customers (ID int, FIRST_NAME varchar, LAST_NAME varchar)")
    cur.execute("insert into customers values (1, 'Jenny', 'P')")
    cur.execute("insert into customers values (2, 'Jasper', 'M')")
    cur.execute("select id, first_name, last_name from customers")

    expected_df = pd.DataFrame.from_records(
        [
            {"ID": 1, "FIRST_NAME": "Jenny", "LAST_NAME": "P"},
            {"ID": 2, "FIRST_NAME": "Jasper", "LAST_NAME": "M"},
        ]
    )
    # integers have dtype int64 (TODO: snowflake returns int8)
    assert_frame_equal(cur.fetch_pandas_all(), expected_df)

    # can refetch
    assert_frame_equal(cur.fetch_pandas_all(), expected_df)


def test_get_result_batches(cur: snowflake.connector.cursor.SnowflakeCursor):
    # no result set
    assert cur.get_result_batches() is None

    cur.execute("create table customers (ID int, FIRST_NAME varchar, LAST_NAME varchar)")
    cur.execute("insert into customers values (1, 'Jenny', 'P')")
    cur.execute("insert into customers values (2, 'Jasper', 'M')")
    cur.execute("select id, first_name, last_name from customers")
    batches = cur.get_result_batches()
    assert batches

    rows = [row for batch in batches for row in batch]
    assert rows == [(1, "Jenny", "P"), (2, "Jasper", "M")]
    assert sum(batch.rowcount for batch in batches) == 2


def test_get_result_batches_duplicate_column_names(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select 1 as a, 2 as a")
    batches = cur.get_result_batches()
    assert batches
    assert [row for batch in batches for row in batch] == [(1, 2)]


def test_get_result_batches_dict(dcur: snowflake.connector.cursor.DictCursor):
    # no result set
    assert dcur.get_result_batches() is None

    dcur.execute("create table customers (ID int, FIRST_NAME varchar, LAST_NAME varchar)")
    dcur.execute("insert into customers values (1, 'Jenny', 'P')")
    dcur.execute("insert into customers values (2, 'Jasper', 'M')")
    dcur.execute("select id, first_name, last_name from customers")
    batches = dcur.get_result_batches()
    assert batches

    rows = [row for batch in batches for row in batch]
    assert rows == [
        {"ID": 1, "FIRST_NAME": "Jenny", "LAST_NAME": "P"},
        {"ID": 2, "FIRST_NAME": "Jasper", "LAST_NAME": "M"},
    ]
    assert sum(batch.rowcount for batch in batches) == 2

    assert_frame_equal(
        batches[0].to_pandas(),
        pd.DataFrame.from_records(
            [
                {"ID": 1, "FIRST_NAME": "Jenny", "LAST_NAME": "P"},
                {"ID": 2, "FIRST_NAME": "Jasper", "LAST_NAME": "M"},
            ]
        ),
    )


def test_sqlstate(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select 'hello world'")
    # sqlstate is None on success
    assert cur.sqlstate is None

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as _:
        cur.execute("select * from this_table_does_not_exist")

    assert cur.sqlstate == "42S02"


def test_description_before_execute(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    assert cur.description is None


def test_execute_replaces_pending_async_result(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute_async("select 1")
    sfqid = cur.sfqid
    assert sfqid
    cur.get_results_from_sfqid(sfqid)

    cur.execute("select 2")
    assert cur.fetchall() == [(2,)]


def test_sfqid(cur: snowflake.connector.cursor.SnowflakeCursor):
    assert not cur.sfqid
    cur.execute("select 1")
    assert cur.sfqid == IsUUID()


def test_execute_async_and_get_results_from_sfqid(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute_async("SELECT 1 AS col1, 2 AS col2")
    sfqid = cur.sfqid
    assert sfqid
    cur.get_results_from_sfqid(sfqid)
    assert cur.fetchall() == [(1, 2)]
    assert cur.description

    cur.execute_async("SELECT 1 AS col1, 2 AS col2 where 1=0")
    sfqid = cur.sfqid
    assert sfqid
    cur.get_results_from_sfqid(sfqid)
    assert cur.fetchall() == []
    assert cur.description


def test_get_results_description_after_source_table_is_dropped(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create temporary table result_description_source as select 42::number(8,2) as answer")
    cur.execute("select answer from result_description_source")
    sfqid = cur.sfqid
    assert sfqid

    cur.execute("drop table result_description_source")
    cur.get_results_from_sfqid(sfqid)
    cur.fetchall()
    assert cur.description
    assert [(c.name, c.type_code, c.precision, c.scale) for c in cur.description] == [("ANSWER", 0, 8, 2)]


def test_get_results_from_sfqid_not_found(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.get_results_from_sfqid("00000000-0000-0000-0000-000000000000")
    with pytest.raises(
        snowflake.connector.errors.DatabaseError, match="Cannot retrieve data on the status of this query"
    ) as exc:
        cur.fetchall()
    assert exc.value.errno == -1


def test_fetch_binary_returns_bytearray(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("select to_binary('ab', 'hex'), null::binary, x''")
    row = cur.fetchone()
    assert row == (bytearray(b"\xab"), None, bytearray())
    assert isinstance(row[0], bytearray)
    assert isinstance(row[2], bytearray)


def test_fetch_binary_dict(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("select to_binary('ab', 'hex') as b, null::binary as n")
    row = dcur.fetchone()
    assert row == {"B": bytearray(b"\xab"), "N": None}
    assert isinstance(row["B"], bytearray)


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("select to_binary('ab', 'hex') as a, 1 as a", {"A": 1}),
        ("select 1 as a, to_binary('ab', 'hex') as a", {"A": bytearray(b"\xab")}),
    ],
)
def test_fetch_binary_dict_duplicate_column_names(
    dcur: snowflake.connector.cursor.DictCursor, sql: str, expected: dict
) -> None:
    dcur.execute(sql)
    row = dcur.fetchone()
    assert row == expected
    assert type(row["A"]) is type(expected["A"])


def test_get_result_batches_binary(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("select to_binary('ab', 'hex')")
    batches = cur.get_result_batches()
    assert batches
    rows = [row for batch in batches for row in batch]
    assert rows == [(bytearray(b"\xab"),)]
    assert isinstance(rows[0], tuple)
    assert isinstance(rows[0][0], bytearray)


def test_cursor_iter_interleaved_with_fetchone(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute("select * from values (1), (2), (3) order by 1")
    assert cur.fetchone() == (1,)
    assert next(cur) == (2,)
    assert list(cur) == [(3,)]
    assert cur.fetchone() is None


def test_cursor_iter_dict(dcur: snowflake.connector.cursor.DictCursor) -> None:
    dcur.execute("select 1 as a")
    assert list(dcur) == [{"A": 1}]


def test_cursor_iter_before_execute(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc:
        next(cur)
    assert exc.value.errno == 252009


def test_cursor_iter_after_get_results_from_sfqid(cur: snowflake.connector.cursor.SnowflakeCursor) -> None:
    cur.execute_async("select 1")
    sfqid = cur.sfqid
    assert sfqid
    cur.execute("select 2")
    cur.get_results_from_sfqid(sfqid)
    assert list(cur) == [(1,)]


def test_get_query_status_after_execute_async(conn: snowflake.connector.SnowflakeConnection) -> None:
    with conn.cursor() as cur:
        cur.execute_async("select 1")
        sfqid = cur.sfqid
        assert sfqid

    deadline = time.monotonic() + 10
    status = conn.get_query_status(sfqid)
    while conn.is_still_running(status) and time.monotonic() < deadline:
        time.sleep(0.1)
        status = conn.get_query_status(sfqid)
    assert status == QueryStatus.SUCCESS
    assert not conn.is_still_running(status)


def test_get_query_status_unknown_id(conn: snowflake.connector.SnowflakeConnection) -> None:
    status = conn.get_query_status("00000000-0000-0000-0000-000000000000")
    assert status == QueryStatus.NO_DATA
    assert conn.is_still_running(status)


def test_get_query_status_invalid_uuid(conn: snowflake.connector.SnowflakeConnection) -> None:
    with pytest.raises(ValueError, match="Invalid UUID"):
        conn.get_query_status("not-a-uuid")


def test_get_query_status_closed_connection(conn: snowflake.connector.SnowflakeConnection) -> None:
    conn.close()
    assert conn.get_query_status("00000000-0000-0000-0000-000000000000") == QueryStatus.DISCONNECTED
