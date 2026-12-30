import datetime

import pytest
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


def test_param_binder_numbered_and_renumbered():
    expression = sqlglot.parse_one(
        "COPY INTO t FROM (SELECT $1, :2 FROM @stage) PURGE = :1",
        read="snowflake",
    )
    select_ph = next(expression.args["files"][0].find_all(sqlglot.exp.Placeholder))
    purge_ph = expression.args["params"][0].expression

    binder = ParamBinder(expression, [False, 99])
    assert binder.consume(purge_ph) is False
    assert binder.remaining() == [99]
    assert select_ph.name == "1"


def test_param_binder_numbered_dict_and_unconsumed_qmark():
    expression = sqlglot.parse_one(
        "COPY INTO IDENTIFIER(:1) FROM (SELECT $1, ? FROM @stage)",
        read="snowflake",
    )
    id_ph = expression.this.this.this
    select_ph = next(expression.args["files"][0].find_all(sqlglot.exp.Placeholder))

    binder = ParamBinder(expression, {"1": "tbl", "2": 99})
    assert binder.consume(id_ph) == "tbl"
    assert binder.remaining() == {"2": 99}
    assert select_ph.name == "2"


def test_param_binder_repeated_position():
    rep = sqlglot.parse_one("COPY INTO t FROM (SELECT $1, :1 FROM @stage) PURGE = :1", read="snowflake")
    purge_ph = rep.args["params"][0].expression
    binder = ParamBinder(rep, [False])
    assert binder.consume(purge_ph) is False
    assert binder.remaining() == [False]


def test_param_binder_zero_position_errors():
    zero = sqlglot.parse_one("COPY INTO t FROM @stage PURGE = :0", read="snowflake")
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc_zero:
        ParamBinder(zero, [True]).consume(zero.args["params"][0].expression)
    assert exc_zero.value.errno == 1003


def test_param_binder_out_of_bounds_errors():
    oob = sqlglot.parse_one("COPY INTO t FROM @stage FORCE = :2", read="snowflake")
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc_oob:
        ParamBinder(oob, [False]).consume(oob.args["params"][0].expression)
    assert exc_oob.value.errno == 2049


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
        assert cur.execute(
            "SELECT a, b FROM IDENTIFIER(:1) WHERE a = ? AND b = :1",
            {"1": "t_reuse", "2": "42"},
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


def test_show_parameters_numbered_binds():
    with (
        fakesnow.patch(),
        snowflake.connector.connect(database="db1", schema="schema1", paramstyle="numeric") as conn,
        conn.cursor() as cur,
    ):
        rows = cur.execute("SHOW PARAMETERS LIKE :1", ["TIMEZONE"]).fetchall()
        assert len(rows) == 1
        assert rows[0][0] == "TIMEZONE"
        with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc:
            cur.execute("SHOW PARAMETERS LIKE :0", ["TIMEZONE"])
        assert exc.value.errno == 1003
