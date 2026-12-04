import pytest
import sqlglot

from fakesnow.checks import _Core, is_unqualified_table_expression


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


def test_core_check_gives_up_past_its_depth() -> None:
    ctes = ", ".join(["c0 AS (SELECT 1 AS ID)", *(f"c{i} AS (SELECT ID FROM c{i - 1})" for i in range(1, 101))])
    query = sqlglot.parse_one(f"WITH {ctes} SELECT ID FROM c100", read="snowflake")
    selects = [cte.this for cte in query.args["with_"].expressions]

    # worked out from the top, the chain is too deep, so the query isn't taken as a core SELECT
    assert _Core(lambda _: None).entries(query) is None

    # worked out a level at a time from the bottom, as levels are judged, it is
    core = _Core(lambda _: None)
    assert all(core.entries(select) is not None for select in selects)
    assert core.entries(query) is not None
