import pytest
import snowflake.connector

Cursor = snowflake.connector.cursor.SnowflakeCursor


@pytest.mark.parametrize("value", [10**38 - 1, -(10**38 - 1)])
def test_cast_large_number(cur: Cursor, value: int):
    cur.execute(f"select ({value})::number(38,0)")
    result = cur.fetchall()
    assert result == [(value,)]
    assert isinstance(result[0][0], int)
    assert cur.description is not None
    assert cur.description[0].type_code == 0


@pytest.mark.parametrize("type_sql", ["bigint", "number(25,0)"])
def test_cast_large_number_other_integer_types(cur: Cursor, type_sql: str):
    cur.execute(f"select 99999999999999999999::{type_sql}")
    result = cur.fetchall()
    assert result == [(99999999999999999999,)]
    assert isinstance(result[0][0], int)


def test_insert_large_number(cur: Cursor):
    cur.execute("create or replace table large_numbers (n number(38,0))")
    cur.execute("insert into large_numbers values (99999999999999999999), (-99999999999999999999), (1), (null)")
    cur.execute("select n from large_numbers order by n nulls last")
    result = cur.fetchall()
    assert result == [(-99999999999999999999,), (1,), (99999999999999999999,), (None,)]
    assert all(isinstance(row[0], int) for row in result[:3])


def test_insert_bound_large_number(_fakesnow: None):
    with (
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("create or replace table large_numbers (n number)")
        cur.execute("insert into large_numbers values (?)", (99999999999999999999,))
        cur.execute("select n from large_numbers")
        result = cur.fetchall()
        assert result == [(99999999999999999999,)]
        assert isinstance(result[0][0], int)


def test_cast_number_exceeding_38_digits(cur: Cursor):
    with pytest.raises(snowflake.connector.errors.ProgrammingError, match=str(10**38)) as exc_info:
        cur.execute(f"select '{10**38}'::number(38,0)")
    assert (exc_info.value.sqlstate or "").startswith("22")


def test_large_number_dict_cursor(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("select column1::number(38,0) as n from values (99999999999999999999), (null)")
    result = dcur.fetchall()
    assert result == [{"N": 99999999999999999999}, {"N": None}]
    assert isinstance(result[0]["N"], int)


def test_server_large_number(scur: Cursor):
    scur.execute("select 99999999999999999999::number(38,0)")
    result = scur.fetchall()
    assert result == [(99999999999999999999,)]
    assert isinstance(result[0][0], int)
