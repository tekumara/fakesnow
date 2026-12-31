import snowflake.connector
import sqlglot

import fakesnow
from fakesnow.planner import ParamBinder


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
