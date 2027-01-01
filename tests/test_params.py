import datetime

import pytest
import snowflake.connector
import snowflake.connector.errors
import sqlglot

import fakesnow
from fakesnow.params import ParamBinder


def test_param_binder_consumes_by_position():
    expression = sqlglot.parse_one(
        """COPY INTO identifier(?)
            FROM (SELECT id FROM ?)
            ON_ERROR = ?""",
        read="snowflake",
    )
    identifier_ph = expression.this.this.this
    from_ph = expression.args["files"][0].this.args.get("from_").this.this
    on_error_ph = expression.args["params"][0].expression

    binder = ParamBinder(expression, ["tbl", "@stage", "ABORT_STATEMENT"])
    assert binder.consume(identifier_ph) == "tbl"
    assert binder.consume(on_error_ph) == "ABORT_STATEMENT"
    assert binder.remaining() == ["@stage"]
    assert binder.consume(from_ph) == "@stage"
    assert binder.remaining() == []


def test_identifier_bind_reused_alongside_qmark():
    with (
        fakesnow.patch(),
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("CREATE TABLE t_reuse (a VARCHAR, b VARCHAR)")
        cur.execute("INSERT INTO t_reuse VALUES ('42', 't_reuse')")
        assert cur.execute(
            "SELECT a, b FROM IDENTIFIER(?) WHERE a = ? AND b = :1",
            ["t_reuse", "42"],
        ).fetchall() == [("42", "t_reuse")]


def test_with_cte_placeholder_before_identifier():
    with (
        fakesnow.patch(),
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("CREATE TABLE t_cte_id (a VARCHAR)")
        cur.execute("INSERT INTO t_cte_id VALUES ('hit')")
        assert cur.execute(
            "WITH c AS (SELECT ? AS x) SELECT x, a FROM c, IDENTIFIER(?) WHERE a = ?",
            ["lbl", "t_cte_id", "hit"],
        ).fetchall() == [("lbl", "hit")]


def test_insert_overwrite_identifier_numbered_binds():
    with (
        fakesnow.patch(),
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="numeric") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("CREATE TABLE t_ow (id INT)")
        cur.execute("INSERT INTO t_ow VALUES (1), (2)")
        cur.execute("INSERT OVERWRITE INTO IDENTIFIER(:1) VALUES (:2)", ["t_ow", 42])
        assert cur.execute("SELECT id FROM t_ow").fetchall() == [(42,)]


def test_nested_dateadd_qmark_preserves_snowflake_order():
    with (
        fakesnow.patch(),
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor() as cur,
    ):
        cur.execute("CREATE TABLE t_ord (x INT)")
        cur.execute("INSERT INTO t_ord VALUES (1)")
        assert cur.execute(
            "SELECT DATEADD('day', ?, DATEADD('month', ?, DATE '2024-01-30'))",
            [1, 2],
        ).fetchall() == [(datetime.date(2024, 3, 31),)]
        assert cur.execute(
            "SELECT DATEADD('day', ?, DATEADD('month', ?, DATE '2024-01-30')) FROM IDENTIFIER(?)",
            [1, 2, "t_ord"],
        ).fetchall() == [(datetime.date(2024, 3, 31),)]


@pytest.mark.parametrize("params", [["x"], None])
def test_select_zero_numbered_bind_errors(params: list[str] | None) -> None:
    with (
        fakesnow.patch(),
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="numeric") as conn,
        conn.cursor() as cur,
    ):
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc:
            cur.execute("SELECT :0", params)
        assert exc.value.errno == 2049
        assert exc.value.sqlstate == "42601"


def test_mixed_reused_numbered_and_qmark_binds() -> None:
    with (
        fakesnow.patch(),
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor() as cur,
    ):
        assert cur.execute("select :1 as a, :1 as b, ? as c", [1]).fetchall() == [(1, 1, 1)]


def test_param_approx_percentile_rank() -> None:
    with (
        fakesnow.patch(),
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="qmark") as conn,
        conn.cursor() as cur,
    ):
        cur.execute(
            "select approx_percentile(column1, ?), approx_percentile(column1, ?) from values (1), (2), (3), (4), (5)",
            (0.5, 1),
        )
        assert cur.fetchall() == [(3, 5)]
