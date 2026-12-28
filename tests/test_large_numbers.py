import pytest
import snowflake.connector

Cursor = snowflake.connector.cursor.SnowflakeCursor


@pytest.fixture(params=["cur", "scur"])
def any_cur(request: pytest.FixtureRequest) -> Cursor:
    cursor: Cursor = request.getfixturevalue(request.param)
    return cursor


@pytest.mark.parametrize(
    "value",
    [99999999999999999999, -99999999999999999999, 10**38 - 1, -(10**38 - 1)],
)
def test_cast_large_number(any_cur: Cursor, value: int):
    any_cur.execute(f"select ({value})::number(38,0)")
    result = any_cur.fetchall()
    assert result == [(value,)]
    assert isinstance(result[0][0], int)
    assert any_cur.description is not None
    assert any_cur.description[0].type_code == 0


def test_insert_large_number(any_cur: Cursor):
    any_cur.execute("create or replace table large_numbers (n number(38,0))")
    any_cur.execute("insert into large_numbers values (99999999999999999999), (-99999999999999999999), (1), (null)")
    any_cur.execute("select n from large_numbers order by n nulls last")
    result = any_cur.fetchall()
    assert result == [(-99999999999999999999,), (1,), (99999999999999999999,), (None,)]
    assert all(isinstance(row[0], int) for row in result[:3])


def test_insert_bound_large_number(any_cur: Cursor):
    any_cur.execute("create or replace table large_numbers (n number)")
    any_cur.execute("insert into large_numbers values (%s)", (99999999999999999999,))
    any_cur.execute("select n from large_numbers")
    assert any_cur.fetchall() == [(99999999999999999999,)]


def test_cast_number_exceeding_38_digits(any_cur: Cursor):
    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        any_cur.execute(f"select '{10**38}'::number(38,0)")


def test_large_number_dict_cursor(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("select 99999999999999999999::number(38,0) as n")
    result = dcur.fetchall()
    assert result == [{"N": 99999999999999999999}]
    assert isinstance(result[0]["N"], int)
