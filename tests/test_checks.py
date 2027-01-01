import pytest
import snowflake.connector
import sqlglot

import fakesnow
from fakesnow.planner import is_unqualified_table_expression


def test_check_unqualified_select() -> None:
    assert is_unqualified_table_expression(sqlglot.parse_one("SELECT * FROM customers")) == (True, True)

    assert is_unqualified_table_expression(sqlglot.parse_one("SELECT * FROM jaffles.customers")) == (True, False)

    assert is_unqualified_table_expression(sqlglot.parse_one("SELECT * FROM marts.jaffles.customers")) == (False, False)


def test_check_unqualified_create_table() -> None:
    assert is_unqualified_table_expression(sqlglot.parse_one("CREATE TABLE customers (ID INT)")) == (True, True)

    assert is_unqualified_table_expression(sqlglot.parse_one("CREATE TABLE jaffles.customers (ID INT)")) == (
        True,
        False,
    )


def test_check_unqualified_drop_table() -> None:
    assert is_unqualified_table_expression(sqlglot.parse_one("DROP TABLE customers")) == (True, True)

    assert is_unqualified_table_expression(sqlglot.parse_one("DROP TABLE jaffles.customers")) == (
        True,
        False,
    )


def test_check_unqualified_schema() -> None:
    # assert is_unqualified_table_expression(sqlglot.parse_one("CREATE SCHEMA jaffles")) == (True, False)

    # assert is_unqualified_table_expression(sqlglot.parse_one("CREATE SCHEMA marts.jaffles")) ==  (False, False)

    assert is_unqualified_table_expression(sqlglot.parse_one("USE SCHEMA jaffles")) == (True, False)

    assert is_unqualified_table_expression(sqlglot.parse_one("USE SCHEMA marts.jaffles")) == (False, False)


def test_check_unqualified_database() -> None:
    assert is_unqualified_table_expression(sqlglot.parse_one("CREATE DATABASE marts")) == (False, False)

    assert is_unqualified_table_expression(sqlglot.parse_one("USE DATABASE marts")) == (False, False)


def test_check_unqualified_select_cte_uses_base_table() -> None:
    expression = sqlglot.parse_one("WITH cte AS (SELECT * FROM marts.jaffles.customers) SELECT * FROM cte")

    assert is_unqualified_table_expression(expression) == (False, False)


def test_check_cte_with_mixed_qualification_uses_all_base_tables() -> None:
    expression = sqlglot.parse_one(
        "WITH cte AS (SELECT * FROM marts.jaffles.customers JOIN orders ON TRUE) SELECT * FROM cte"
    )

    assert is_unqualified_table_expression(expression) == (True, True)


def test_check_table_function_does_not_require_current_database() -> None:
    expression = sqlglot.parse_one("SELECT * FROM table(flatten([1, 2]))", read="snowflake")

    assert is_unqualified_table_expression(expression) == (False, False)


@pytest.mark.parametrize(
    "sql,expected",
    [
        # inner join
        ("SELECT * FROM a INNER JOIN b ON a.id = b.id", (True, True)),
        ("SELECT * FROM marts.jaffles.a INNER JOIN marts.jaffles.b ON a.id = b.id", (False, False)),
        ("SELECT * FROM marts.jaffles.a INNER JOIN jaffles.b ON a.id = b.id", (True, False)),
        # cross join
        ("SELECT * FROM a CROSS JOIN b", (True, True)),
        ("SELECT * FROM marts.jaffles.a CROSS JOIN marts.jaffles.b", (False, False)),
        ("SELECT * FROM marts.jaffles.a CROSS JOIN jaffles.b", (True, False)),
        # outer join
        ("SELECT * FROM a LEFT OUTER JOIN jaffles.b AS B ON a.id = b.id", (True, True)),
        ("SELECT * FROM jaffles.a as A FULL OUTER JOIN b ON a.id = b.id", (True, True)),
        ("SELECT * FROM marts.jaffles.a LEFT OUTER JOIN marts.jaffles.b ON a.id = b.id", (False, False)),
        ("SELECT * FROM marts.jaffles.a FULL OUTER JOIN marts.jaffles.b ON a.id = b.id", (False, False)),
        ("SELECT * FROM marts.jaffles.a LEFT OUTER JOIN jaffles.b ON a.id = b.id", (True, False)),
        ("SELECT * FROM marts.jaffles.a FULL OUTER JOIN jaffles.b ON a.id = b.id", (True, False)),
    ],
)
def test_check_unqualified_joins(sql: str, expected: tuple[bool, bool]) -> None:
    assert is_unqualified_table_expression(sqlglot.parse_one(sql)) == expected


@pytest.mark.parametrize(
    "sql,expected",
    [
        # pivoted/unpivoted CTE (including alias colliding with CTE name)
        (
            "WITH t AS (SELECT 1 AS a, 2 AS b) SELECT * FROM t UNPIVOT (v FOR m IN (a, b)) AS t",
            (False, False),
        ),
        # case-folding and quoting
        ("WITH T AS (SELECT 1 AS id) SELECT id FROM t", (False, False)),
        ('WITH "T" AS (SELECT 1 AS id) SELECT id FROM t', (False, False)),
        ('WITH "t" AS (SELECT 1 AS a, 2 AS b) SELECT * FROM "t" UNPIVOT (v FOR m IN (a, b))', (False, False)),
        ('WITH "t" AS (SELECT 1 AS a, 2 AS b) SELECT * FROM t UNPIVOT (v FOR m IN (a, b))', (True, True)),
        ('WITH t AS (SELECT 1 AS id) SELECT id FROM "t"', (True, True)),
        # qualified or non-CTE table references
        ("WITH t AS (SELECT 1 AS a, 2 AS b) SELECT * FROM db1..t UNPIVOT (v FOR m IN (a, b))", (False, True)),
        ("WITH t AS (SELECT * FROM t UNPIVOT (v FOR m IN (a, b))) SELECT * FROM t", (True, True)),
        ("SELECT * FROM t UNPIVOT (v FOR m IN (a, b))", (True, True)),
    ],
)
def test_check_cte_qualification(sql: str, expected: tuple[bool, bool]) -> None:
    assert is_unqualified_table_expression(sqlglot.parse_one(sql, read="snowflake")) == expected


@pytest.mark.parametrize(
    "sql,expected",
    [
        (
            "with t as (select 1 as id, 10 as a, 20 as b) "
            "select id, metric, val from t unpivot (val for metric in (a, b)) order by metric",
            [(1, "A", 10), (1, "B", 20)],
        ),
        (
            "with t as (select 1 as id, 'a' as metric, 10 as val union all select 1, 'b', 20) "
            "select * from t pivot (sum(val) for metric in ('a', 'b'))",
            [(1, 10, 20)],
        ),
        ("with T as (select 1 as id) select id from t", [(1,)]),
    ],
)
def test_cte_without_current_schema(sql: str, expected: list[tuple[object, ...]]) -> None:
    with fakesnow.patch(), snowflake.connector.connect(database="db1") as conn, conn.cursor() as cur:
        cur.execute(sql)
        assert cur.fetchall() == expected
