import pytest
import snowflake.connector.errors
import sqlglot
from sqlglot import Expr, exp

from fakesnow.backend import encode_ident, raw_identifier
from fakesnow.dialect import FakesnowDuckDB, parse_one
from fakesnow.lowering import (
    alias_in_join,
    indices_to_json_extract,
)


def assert_unique_nodes_with_correct_parents(expression: Expr) -> None:
    # transforms occur in place (ie: use copy=False). SQLGlot nodes have one parent pointer, so a shared subtree can
    # make later transforms rewrite the wrong occurrence or leave one partially transformed. This helper checks that
    # the transformed AST has unique nodes with correct parent pointers.
    seen = set()
    for node in expression.walk():
        assert id(node) not in seen, f"{node.sql()} appears more than once"
        seen.add(id(node))
        for child in node.iter_expressions():
            assert child.parent is node, f"{child.sql()} is not attached to its parent"


def _gen(sql: str) -> str:
    return parse_one(sql).sql(dialect=FakesnowDuckDB)


def test_alias_in_join_copies_the_aliased_expression() -> None:
    expression = sqlglot.parse_one("SELECT SUBSTR(T.COL, 4) AS ALIAS FROM T JOIN J ON ALIAS = J.COL")

    assert_unique_nodes_with_correct_parents(expression.transform(alias_in_join, copy=False))


def test_alias_in_join_parenthesizes_compound_expression() -> None:
    expression = sqlglot.parse_one("SELECT L.ID + 1 AS K FROM L JOIN R ON K = R.VAL")
    assert expression.transform(alias_in_join).sql() == "SELECT L.ID + 1 AS K FROM L JOIN R ON (L.ID + 1) = R.VAL"
    conn = sqlglot.parse_one("SELECT L.A OR L.B AS F FROM L JOIN R ON F AND R.FLAG")
    assert conn.transform(alias_in_join).sql() == "SELECT L.A OR L.B AS F FROM L JOIN R ON (L.A OR L.B) AND R.FLAG"


def test_array_size_of_array_agg_within_group() -> None:
    assert _gen("SELECT ARRAY_SIZE(ARRAY_AGG(ID) WITHIN GROUP (ORDER BY ID)) FROM TABLE1") == (
        "SELECT CASE WHEN JSON_TYPE(TO_JSON(ARRAY_AGG(ID ORDER BY ID) FILTER(WHERE ID IS NOT NULL))) = 'ARRAY' "
        "THEN JSON_ARRAY_LENGTH(TO_JSON(ARRAY_AGG(ID ORDER BY ID) FILTER(WHERE ID IS NOT NULL))) END FROM TABLE1"
    )


def test_indices_to_object() -> None:
    # Keys with special characters (e.g. periods) must use direct key lookup instead of
    # JSONPath dot notation, otherwise DuckDB interprets dots as path separators.
    assert (
        sqlglot.parse_one("SELECT meta['key.with.period'] FROM semi")
        .transform(indices_to_json_extract)
        .sql(dialect="duckdb")
        == "SELECT meta -> 'key.with.period' FROM \"semi\""
    )

    assert (
        sqlglot.parse_one("SELECT meta['key.with.period']::varchar FROM semi", read="snowflake")
        .transform(indices_to_json_extract)
        .sql(dialect="duckdb")
        == "SELECT CAST(meta ->> 'key.with.period' AS TEXT) FROM \"semi\""
    )


def test_json_extract_precedence() -> None:
    assert _gen("SELECT col FROM t WHERE col:K1:K2 > 0") == "SELECT col FROM t WHERE (col -> '$.K1.K2') > 0"
    assert _gen("SELECT col:a BETWEEN 1 AND 2 FROM t") == "SELECT (col -> '$.a') BETWEEN 1 AND 2 FROM t"
    assert _gen("SELECT -col:a FROM t") == "SELECT -(col -> '$.a') FROM t"


def test_object_construct_star_ilike_left_untransformed() -> None:
    # a filtered star selects a subset of the columns, which isn't supported yet, so it's
    # left alone rather than transformed into every column
    assert _gen("SELECT OBJECT_CONSTRUCT(* ILIKE 'a%') FROM tbl") == "SELECT STAR_MAP(* ILIKE 'a%') FROM tbl"


def test_semi_structured_types_nested_in_map_and_not_null() -> None:
    # structured types nested inside a type that isn't itself converted
    assert _gen("CREATE TABLE table1 (name MAP(VARCHAR, ARRAY(INT)))") == "CREATE TABLE table1 (name MAP(TEXT, JSON))"
    assert (
        _gen("CREATE TABLE table1 (name OBJECT(a INT NOT NULL) NOT NULL)") == "CREATE TABLE table1 (name JSON NOT NULL)"
    )


def test_timestamp_ntz_ns() -> None:
    assert _gen("CREATE TABLE table1(ts TIMESTAMP_NTZ(9))") == "CREATE TABLE table1 (ts TIMESTAMP)"


@pytest.mark.parametrize("fn", ["to_number", "to_decimal", "to_numeric"])
def test_to_number_format_not_implemented(fn: str) -> None:
    for bad in (f"SELECT {fn}('100', 'TM9')", f"SELECT {fn}('100', 'TM9', 10)", f"SELECT {fn}('100', 'TM9', 10, 2)"):
        with pytest.raises(NotImplementedError):
            _gen(bad)


def test_fakesnow_duckdb_encodes_quoted_identifiers_at_codegen() -> None:
    assert _gen('SELECT "lower_col", UPPER_COL FROM "my_table"') == (
        f'SELECT "{encode_ident("lower_col")}", UPPER_COL FROM "{encode_ident("my_table")}"'
    )
    raw = exp.select(exp.Column(this=raw_identifier("parquet_col", quoted=True)))
    assert raw.sql(dialect=FakesnowDuckDB) == 'SELECT "parquet_col"'


def test_sha256_passthrough_and_arity() -> None:
    # values with hash length other than 256 are not transformed to SHA256
    assert (
        _gen("insert into table1 (name) select sha2('foo', 224)") == "INSERT INTO table1 (name) SELECT SHA2('foo', 224)"
    )
    assert (
        _gen("insert into table1 (name) select sha2_hex('foo', 224)")
        == "INSERT INTO table1 (name) SELECT SHA2('foo', 224)"
    )

    # values with unrecognised args signature fail parsing
    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        parse_one("insert into table1 (name) select sha2_hex()")
    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        parse_one("insert into table1 (name) select sha2_hex('foo', 256, 'wtf')")


def test_sha256_binary() -> None:
    # snowflake default sha2 length is 256
    assert (
        _gen("insert into table1 (name) select sha2_binary('foo')")
        == "INSERT INTO table1 (name) SELECT UNHEX(SHA256('foo'))"
    )
    assert (
        _gen("insert into table1 (name) select sha2_binary('foo', 256)")
        == "INSERT INTO table1 (name) SELECT UNHEX(SHA256('foo'))"
    )

    # values with hash length other than 256 are not transformed to SHA256
    assert (
        _gen("insert into table1 (name) select sha2_binary('foo', 224)")
        == "INSERT INTO table1 (name) SELECT SHA2_BINARY('foo', 224)"
    )

    # values with unrecognised args signature fail parsing
    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        parse_one("insert into table1 (name) select sha2_binary()")
    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        parse_one("insert into table1 (name) select sha2_binary('foo', 256, 'wtf')")
