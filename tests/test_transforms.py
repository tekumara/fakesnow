import pytest
import snowflake.connector.errors
import sqlglot
from sqlglot import Expr, exp

from fakesnow.backend import encode_ident, raw_identifier
from fakesnow.dialect import FakesnowDuckDB, parse_one
from fakesnow.lowering import (
    alias_in_join,
    create_clone,
    indices_to_json_extract,
    information_schema_fs,
    json_extract_cased_as_varchar,
    json_extract_cast_as_varchar,
    to_date,
    to_timestamp,
    trim_cast_varchar,
    upper_case_unquoted_identifiers,
)
from fakesnow.planner import SqlPlan, plan_statement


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


def test_alias_in_join() -> None:
    assert (
        sqlglot.parse_one("""
            SELECT
                T.COL
                , SUBSTR(T.COL, 4) AS ALIAS
                , J.ANOTHER
            FROM TEST AS T
            LEFT JOIN JOINED AS J
            ON ALIAS = J.COL
        """)
        .transform(alias_in_join)
        .sql()
        == "SELECT T.COL, SUBSTRING(T.COL, 4) AS ALIAS, J.ANOTHER FROM TEST AS T LEFT JOIN JOINED AS J ON SUBSTRING(T.COL, 4) = J.COL"  # noqa: E501
    )

    # aliased column has table identifier
    assert (
        sqlglot.parse_one("""
            SELECT
                R.MY_DATE AS R_DATE /* aliased column has table identifier */
            FROM REVENUES AS R
            LEFT JOIN FXRATES AS F
            ON R.R_DATE = F.MY_DATE;
        """)
        .transform(alias_in_join)
        .sql()
        == "SELECT R.MY_DATE AS R_DATE /* aliased column has table identifier */ FROM REVENUES AS R LEFT JOIN FXRATES AS F ON R.R_DATE = F.MY_DATE"  # noqa: E501
    )


def test_alias_in_join_copies_the_aliased_expression() -> None:
    expression = sqlglot.parse_one("SELECT SUBSTR(T.COL, 4) AS ALIAS FROM T JOIN J ON ALIAS = J.COL")

    assert_unique_nodes_with_correct_parents(expression.transform(alias_in_join, copy=False))


def test_alias_in_join_parenthesizes_compound_expression() -> None:
    expression = sqlglot.parse_one("SELECT L.ID + 1 AS K FROM L JOIN R ON K = R.VAL")
    assert expression.transform(alias_in_join).sql() == "SELECT L.ID + 1 AS K FROM L JOIN R ON (L.ID + 1) = R.VAL"
    conn = sqlglot.parse_one("SELECT L.A OR L.B AS F FROM L JOIN R ON F AND R.FLAG")
    assert conn.transform(alias_in_join).sql() == "SELECT L.A OR L.B AS F FROM L JOIN R ON (L.A OR L.B) AND R.FLAG"


def test_array_size() -> None:
    assert (
        _gen("""select array_size(parse_json('["a","b"]'))""")
        == """SELECT CASE WHEN JSON_TYPE(JSON('["a","b"]')) = 'ARRAY' THEN JSON_ARRAY_LENGTH(JSON('["a","b"]')) END"""
    )


def test_array_size_of_array_agg_within_group() -> None:
    assert _gen("SELECT ARRAY_SIZE(ARRAY_AGG(ID) WITHIN GROUP (ORDER BY ID)) FROM TABLE1") == (
        "SELECT CASE WHEN JSON_TYPE(TO_JSON(ARRAY_AGG(ID ORDER BY ID) FILTER(WHERE ID IS NOT NULL))) = 'ARRAY' "
        "THEN JSON_ARRAY_LENGTH(TO_JSON(ARRAY_AGG(ID ORDER BY ID) FILTER(WHERE ID IS NOT NULL))) END FROM TABLE1"
    )


def test_array_agg() -> None:
    assert (
        _gen("SELECT ARRAY_AGG(name) AS names FROM table1")
        == "SELECT TO_JSON(ARRAY_AGG(name) FILTER(WHERE name IS NOT NULL)) AS names FROM table1"
    )

    assert (
        _gen("SELECT DISTINCT ID, ANOTHER, ARRAY_AGG(DISTINCT COL) OVER(PARTITION BY ID) AS COLS FROM TEST")
        == "SELECT DISTINCT ID, ANOTHER, TO_JSON(ARRAY_AGG(DISTINCT COL) FILTER(WHERE COL IS NOT NULL) OVER (PARTITION BY ID)) AS COLS FROM TEST"  # noqa: E501
    )


def test_array_flatten() -> None:
    assert _gen("SELECT ARRAY_FLATTEN(ARRAY_AGG(x)) FROM t") == (
        "SELECT CAST(FLATTEN(CAST(CAST(TO_JSON(ARRAY_AGG(x) FILTER(WHERE x IS NOT NULL)) AS JSON) AS JSON[][])) AS JSON) FROM t"  # noqa: E501
    )


def test_array_agg_within_group() -> None:
    assert (
        _gen("SELECT someid, ARRAY_AGG(DISTINCT id) WITHIN GROUP (ORDER BY id) AS ids FROM example GROUP BY someid")
        == "SELECT someid, TO_JSON(ARRAY_AGG(DISTINCT id ORDER BY id) FILTER(WHERE id IS NOT NULL)) AS ids FROM example GROUP BY someid"  # noqa: E501
    )

    assert (
        _gen(
            "SELECT someid, ARRAY_AGG(id) WITHIN GROUP (ORDER BY id DESC) AS ids FROM example WHERE someid IS NOT NULL GROUP BY someid"  # noqa: E501
        )
        == "SELECT someid, TO_JSON(ARRAY_AGG(id ORDER BY id DESC NULLS FIRST) FILTER(WHERE id IS NOT NULL)) AS ids FROM example WHERE NOT someid IS NULL GROUP BY someid"  # noqa: E501
    )

    assert (
        _gen("SELECT ARRAY_AGG(id) FROM example")
        == "SELECT TO_JSON(ARRAY_AGG(id) FILTER(WHERE id IS NOT NULL)) FROM example"
    )


def test_object_agg() -> None:
    expected = "SELECT TO_JSON(MAP(LIST(key_col) FILTER(WHERE NOT key_col IS NULL AND NOT value_col IS NULL), LIST(value_col) FILTER(WHERE NOT key_col IS NULL AND NOT value_col IS NULL))) FROM test_table"  # noqa: E501
    assert _gen("SELECT OBJECT_AGG(key_col, value_col) FROM test_table") == expected

    expected = "SELECT TO_JSON(MAP(LIST(key_col) FILTER(WHERE NOT key_col IS NULL AND NOT value_col IS NULL), LIST(value_col) FILTER(WHERE NOT key_col IS NULL AND NOT value_col IS NULL))) AS obj FROM test_table GROUP BY id"  # noqa: E501
    assert _gen("SELECT OBJECT_AGG(key_col, value_col) AS obj FROM test_table GROUP BY id") == expected

    assert _gen("SELECT id FROM test_table") == "SELECT id FROM test_table"


def test_create_clone() -> None:
    assert (
        sqlglot.parse_one("create table customers2 clone db1.schema1.customer").transform(create_clone).sql()
        == "CREATE TABLE customers2 AS SELECT * FROM db1.schema1.customer"
    )


def test_drop_schema_cascade() -> None:
    assert _gen("drop schema schema1") == "DROP SCHEMA schema1 CASCADE"


@pytest.mark.parametrize("unit", ["DAY", "WEEK", "MONTH", "YEAR"])
def test_dateadd_date_cast(unit: str) -> None:
    assert (
        _gen(f"SELECT DATEADD({unit}, 3, '2023-03-03'::DATE) as D")
        == f"SELECT CAST(CAST('2023-03-03' AS DATE) + INTERVAL 3 {unit} AS DATE) AS D"
    )
    assert (
        _gen(f"SELECT DATEADD({unit.lower()}, col-1, CAST('2023-04-02' AS DATE))")
        == f"SELECT CAST(CAST('2023-04-02' AS DATE) + INTERVAL (_FS_GLOBAL.MAIN._FS_ROUND_INC(col - 1)) {unit} AS DATE)"
    )
    assert (
        _gen(f"SELECT DATEADD({unit}, 3, col::DATE) as D")
        == f"SELECT CAST(CAST(col AS DATE) + INTERVAL 3 {unit} AS DATE) AS D"
    )
    assert (
        _gen(f"SELECT DATEADD({unit}, 3, col) as D")
        == f"SELECT _FS_GLOBAL.MAIN._FS_DATE_ADD_D(col, INTERVAL 3 {unit}) AS D"
    )


def test_dateadd_string_literal_timestamp_cast() -> None:
    assert (
        _gen("SELECT DATEADD(DAY, 3, '2023-03-03') as D")
        == "SELECT CAST('2023-03-03' AS TIMESTAMP) + INTERVAL 3 DAY AS D"
    )
    assert (
        _gen("SELECT DATEADD(MONTH, 3, '2023-03-03') as D")
        == "SELECT CAST('2023-03-03' AS TIMESTAMP) + INTERVAL 3 MONTH AS D"
    )


def test_datediff_string_literal_timestamp_cast() -> None:
    assert (
        _gen("SELECT DATEDIFF(DAY, somecolumn, '2023-04-02') AS D")
        == "SELECT DATE_DIFF('DAY', somecolumn, CAST('2023-04-02' AS TIMESTAMP)) AS D"
    )
    assert (
        _gen("SELECT DATEDIFF(HOUR, '2023-04-02', somecolumn) AS D")
        == "SELECT _FS_GLOBAL.MAIN._FS_DATE_DIFF('HOUR', CAST('2023-04-02' AS TIMESTAMP), somecolumn) AS D"
    )
    assert (
        _gen("SELECT DATEDIFF(week, '2023-04-02', '2023-03-02') AS D")
        == "SELECT DATE_DIFF('WEEK', _FS_GLOBAL.MAIN._FS_DATE_TRUNC('WEEK', CAST('2023-04-02' AS TIMESTAMP)), _FS_GLOBAL.MAIN._FS_DATE_TRUNC('WEEK', CAST('2023-03-02' AS TIMESTAMP))) AS D"  # noqa: E501
    )
    assert _gen("SELECT DATEDIFF(minute, c1, c2) AS D") == "SELECT _FS_GLOBAL.MAIN._FS_DATE_DIFF('MINUTE', c1, c2) AS D"


def test_float_to_double() -> None:
    assert (
        _gen("create table example (f float, f4 float4, f8 float8, d double, r real)")
        == "CREATE TABLE example (f DOUBLE, f4 DOUBLE, f8 DOUBLE, d DOUBLE, r DOUBLE)"
    )


def test_identifier() -> None:
    def planned_expr(sql: str, params: list[str] | None = None) -> Expr:
        plan = plan_statement(
            parse_one(sql),
            current_database="DB1",
            current_schema="SCHEMA1",
            database_set=True,
            schema_set=True,
            variables={},
            params=params,
        )
        assert isinstance(plan, SqlPlan)
        return plan.steps[0].expression

    assert planned_expr("select * from identifier('example')").sql() == "SELECT * FROM example"
    assert planned_expr("""select * from identifier('foo.bar."baz"')""") == sqlglot.parse_one(
        """SELECT * FROM foo.bar."baz" """
    )
    assert planned_expr("""select * from identifier('"foo.bar.baz"')""") == sqlglot.parse_one(
        """SELECT * FROM "foo.bar.baz" """
    )
    assert planned_expr("select * from identifier(?)", ["example"]).sql() == "SELECT * FROM example"
    assert planned_expr("select * from identifier(?)", ['"example"']).sql() == 'SELECT * FROM "example"'


def test_indices_to_object() -> None:
    # DuckDB reserves SEMI for SEMI JOIN, so SQLGlot quotes it as an identifier.
    assert (
        sqlglot.parse_one("SELECT myarray[0] FROM table1").transform(indices_to_json_extract).sql()
        == "SELECT JSON_EXTRACT(myarray, '$[0]') FROM table1"
    )

    assert (
        sqlglot.parse_one("SELECT name['k'] FROM semi").transform(indices_to_json_extract).sql(dialect="duckdb")
        == "SELECT name -> '$.k' FROM \"semi\""
    )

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


def test_integer_precision() -> None:
    assert (
        _gen(
            """
            create table example (
                XNUMBER82 NUMBER(8, 2), XNUMBER NUMBER,  XDECIMAL DECIMAL, XNUMERIC NUMERIC,
                XINT INT, XINTEGER INTEGER, XBIGINT BIGINT, XSMALLINT SMALLINT, XTINYINT TINYINT, XBYTEINT BYTEINT
            )
            """
        )
        == "CREATE TABLE example (XNUMBER82 DECIMAL(8, 2), XNUMBER DECIMAL(38, 0), XDECIMAL DECIMAL(38, 0), XNUMERIC DECIMAL(38, 0), XINT DECIMAL(38, 0), XINTEGER DECIMAL(38, 0), XBIGINT DECIMAL(38, 0), XSMALLINT DECIMAL(38, 0), XTINYINT DECIMAL(38, 0), XBYTEINT DECIMAL(38, 0))"  # noqa: E501
    )


def test_information_schema_fs() -> None:
    assert (
        sqlglot.parse_one("SELECT * FROM INFORMATION_SCHEMA.COLUMNS").transform(information_schema_fs).sql()
        == "SELECT * FROM _FS_INFORMATION_SCHEMA._FS_COLUMNS"
    )
    assert (
        sqlglot.parse_one("SELECT * FROM INFORMATION_SCHEMA.TABLES").transform(information_schema_fs).sql()
        == "SELECT * FROM _FS_INFORMATION_SCHEMA._FS_TABLES"
    )
    assert (
        sqlglot.parse_one("SELECT * FROM INFORMATION_SCHEMA.VIEWS").transform(information_schema_fs).sql()
        == "SELECT * FROM _FS_INFORMATION_SCHEMA._FS_VIEWS"
    )
    assert (
        sqlglot.parse_one("SELECT * FROM INFORMATION_SCHEMA.SCHEMATA").transform(information_schema_fs).sql()
        == "SELECT * FROM _FS_INFORMATION_SCHEMA._FS_SCHEMATA"
    )
    assert (
        sqlglot.parse_one("SELECT * FROM INFORMATION_SCHEMA.LOAD_HISTORY").transform(information_schema_fs).sql()
        == "SELECT * FROM _FS_INFORMATION_SCHEMA._FS_LOAD_HISTORY"
    )


def test_json_extract_cased_as_varchar() -> None:
    assert (
        sqlglot.parse_one(
            """select upper(parse_json('{"fruit":"banana"}'):fruit)""",
            read="snowflake",
        )
        .transform(json_extract_cased_as_varchar)
        .sql(dialect="duckdb")
        == """SELECT UPPER(JSON('{"fruit":"banana"}') ->> '$.fruit')"""
    )
    assert (
        sqlglot.parse_one(
            """select lower(parse_json('{"fruit":"banana"}'):fruit)""",
            read="snowflake",
        )
        .transform(json_extract_cased_as_varchar)
        .sql(dialect="duckdb")
        == """SELECT LOWER(JSON('{"fruit":"banana"}') ->> '$.fruit')"""
    )


def test_json_extract_cast_as_varchar() -> None:
    assert (
        sqlglot.parse_one(
            """select parse_json('{"fruit":"banana"}'):fruit::varchar""",
            read="snowflake",
        )
        .transform(json_extract_cast_as_varchar)
        .sql(dialect="duckdb")
        == """SELECT CAST(JSON('{"fruit":"banana"}') ->> '$.fruit' AS TEXT)"""
    )

    assert (
        sqlglot.parse_one(
            """select parse_json('{"count":"9000"}'):count::number""",
            read="snowflake",
        )
        .transform(json_extract_cast_as_varchar)
        .sql(dialect="duckdb")
        == """SELECT CAST(JSON('{"count":"9000"}') ->> '$.count' AS DECIMAL(38, 0))"""
    )


def test_json_extract_precedence() -> None:
    assert _gen("SELECT col FROM t WHERE col:K1:K2 > 0") == "SELECT col FROM t WHERE (col -> '$.K1.K2') > 0"
    assert _gen("SELECT col:a BETWEEN 1 AND 2 FROM t") == "SELECT (col -> '$.a') BETWEEN 1 AND 2 FROM t"
    assert _gen("SELECT -col:a FROM t") == "SELECT -(col -> '$.a') FROM t"


def test_object_construct() -> None:
    assert (
        _gen("SELECT OBJECT_CONSTRUCT('a',1,'b','BBBB','c',null,'d',PARSE_JSON('NULL'),null,'foo')")
        == "SELECT _FS_GLOBAL.MAIN._FS_OBJECT_CONSTRUCT(['a', 'b', 'c', 'd', NULL], [TO_JSON(1), TO_JSON('BBBB'), TO_JSON(NULL), TO_JSON(JSON('NULL')), TO_JSON('foo')], FALSE)"  # noqa: E501
    )

    assert (
        _gen(
            "SELECT OBJECT_CONSTRUCT( 'k1', 'v1', 'k2', CASE WHEN ZEROIFNULL(col) + 1 >= 2 THEN 'v2' ELSE NULL END, 'k3', 'v3')"  # noqa: E501
        )
        == "SELECT _FS_GLOBAL.MAIN._FS_OBJECT_CONSTRUCT(['k1', 'k2', 'k3'], [TO_JSON('v1'), TO_JSON(CASE WHEN CASE WHEN col IS NULL THEN 0 ELSE col END + 1 >= 2 THEN 'v2' ELSE NULL END), TO_JSON('v3')], FALSE)"  # noqa: E501
    )

    assert (
        _gen("SELECT OBJECT_CONSTRUCT_KEEP_NULL('a',1,'b','BBBB','c',null,'d',PARSE_JSON('NULL'),null,'foo')")
        == "SELECT _FS_GLOBAL.MAIN._FS_OBJECT_CONSTRUCT(['a', 'b', 'c', 'd', NULL], [TO_JSON(1), TO_JSON('BBBB'), TO_JSON(NULL), TO_JSON(JSON('NULL')), TO_JSON('foo')], TRUE)"  # noqa: E501
    )

    assert (
        _gen("select {'K1': {'K2': 1}}")
        == "SELECT _FS_GLOBAL.MAIN._FS_OBJECT_CONSTRUCT(['K1'], [TO_JSON(_FS_GLOBAL.MAIN._FS_OBJECT_CONSTRUCT(['K2'], [TO_JSON(1)], FALSE))], FALSE)"  # noqa: E501
    )


def test_object_construct_star() -> None:
    assert (
        _gen("SELECT OBJECT_CONSTRUCT(*) FROM tbl")
        == "SELECT _FS_GLOBAL.MAIN._FS_OBJECT_CONSTRUCT_STAR(STRUCT_PACK(*COLUMNS(*))) FROM tbl"
    )

    assert _gen("SELECT OBJECT_CONSTRUCT_KEEP_NULL(*) FROM tbl") == "SELECT TO_JSON(STRUCT_PACK(*COLUMNS(*))) FROM tbl"

    assert (
        _gen("SELECT OBJECT_CONSTRUCT(t.*) FROM tbl AS t")
        == "SELECT _FS_GLOBAL.MAIN._FS_OBJECT_CONSTRUCT_STAR(t) FROM tbl AS t"
    )

    # a filtered star selects a subset of the columns, which isn't supported yet, so it's
    # left alone rather than transformed into every column
    assert _gen("SELECT OBJECT_CONSTRUCT(* ILIKE 'a%') FROM tbl") == "SELECT STAR_MAP(* ILIKE 'a%') FROM tbl"


def test_regex_replace() -> None:
    assert _gen("SELECT regexp_replace('abc123', '\\\\D', '')") == "SELECT REGEXP_REPLACE('abc123', '\\D', '', 'g')"


def test_regex_substr() -> None:
    assert (
        _gen("SELECT regexp_substr(string1, 'the\\\\W+\\\\w+')")
        == "SELECT ARRAY_EXTRACT(REGEXP_EXTRACT_ALL(string1, 'the\\W+\\w+'), 1)"
    )

    assert (
        _gen("SELECT regexp_substr('abc123', '([a-z]+)', 1, 1, 'e')")
        == "SELECT ARRAY_EXTRACT(LIST_TRANSFORM(REGEXP_EXTRACT_ALL('abc123', '([a-z]+)', 1), LAMBDA x : COALESCE(x, '')), 1)"  # noqa: E501
    )


def test_sample() -> None:
    assert (
        _gen("SELECT * FROM example USING SAMPLE (50) SEED (420)")
        == "SELECT * FROM example USING SAMPLE BERNOULLI (50 PERCENT) REPEATABLE (420)"
    )


def test_semi_structured_types() -> None:
    assert _gen("CREATE TABLE table1 (name object)") == "CREATE TABLE table1 (name JSON)"
    assert _gen("CREATE TABLE table1 (name array)") == "CREATE TABLE table1 (name JSON)"
    assert _gen("CREATE TABLE table1 (name variant)") == "CREATE TABLE table1 (name JSON)"


def test_semi_structured_types_structured() -> None:
    for sql in [
        "CREATE TABLE table1 (name ARRAY(VARCHAR))",
        "CREATE TABLE table1 (name ARRAY(ARRAY(INT)))",
        "CREATE TABLE table1 (name OBJECT(a INT))",
        "CREATE TABLE table1 (name OBJECT(a INT, b VARCHAR))",
    ]:
        assert _gen(sql) == "CREATE TABLE table1 (name JSON)"

    # structured types nested inside a type that isn't itself converted
    assert _gen("CREATE TABLE table1 (name MAP(VARCHAR, ARRAY(INT)))") == "CREATE TABLE table1 (name MAP(TEXT, JSON))"
    assert (
        _gen("CREATE TABLE table1 (name OBJECT(a INT NOT NULL) NOT NULL)") == "CREATE TABLE table1 (name JSON NOT NULL)"
    )
    assert _gen("SELECT col::ARRAY(VARCHAR)") == "SELECT CAST(col AS JSON)"
    assert _gen("SELECT col::OBJECT(a INT)") == "SELECT CAST(col AS JSON)"


def test_split() -> None:
    assert (
        _gen("SELECT split('a,b,c', ',')")
        == "SELECT TO_JSON(CASE WHEN ',' IS NULL THEN NULL WHEN ',' = '' THEN ['a,b,c'] ELSE STR_SPLIT('a,b,c', ',') END)"  # noqa: E501
    )


def test_timestamp_ntz_ns() -> None:
    assert _gen("CREATE TABLE table1(ts TIMESTAMP_NTZ(9))") == "CREATE TABLE table1 (ts TIMESTAMP)"


def test_to_date() -> None:
    assert (
        sqlglot.parse_one("SELECT to_date(to_timestamp(0))").transform(to_date).sql()
        == "SELECT CAST(TO_TIMESTAMP(0) AS DATE)"
    )


def test_to_decimal() -> None:
    assert _gen("SELECT to_decimal('1.245',10,2)") == "SELECT CAST('1.245' AS DECIMAL(10, 2))"


def test_try_to_decimal() -> None:
    assert _gen("SELECT try_to_decimal('1.245',10,2)") == "SELECT TRY_CAST('1.245' AS DECIMAL(10, 2))"


def test_to_timestamp() -> None:
    assert (
        sqlglot.parse_one("SELECT to_timestamp(0)", read="snowflake").transform(to_timestamp).sql(dialect="duckdb")
        == "SELECT _FS_GLOBAL.MAIN._FS_TO_TIMESTAMP(0, 0)"
    )

    assert (
        sqlglot.parse_one("SELECT to_timestamp(1752253006000, 3)", read="snowflake")
        .transform(to_timestamp)
        .sql(dialect="duckdb")
        == "SELECT _FS_GLOBAL.MAIN._FS_TO_TIMESTAMP(1752253006000, 3)"
    )


def test_to_variant() -> None:
    assert _gen("SELECT TO_VARIANT('hello')") == "SELECT TO_JSON('hello')"
    assert (
        _gen("SELECT TO_VARIANT(OBJECT_CONSTRUCT('a', 1, 'b', 2))")
        == "SELECT TO_JSON(_FS_GLOBAL.MAIN._FS_OBJECT_CONSTRUCT(['a', 'b'], [TO_JSON(1), TO_JSON(2)], FALSE))"
    )


@pytest.mark.parametrize("fn", ["to_number", "to_decimal", "to_numeric"])
def test_to_number_variants(fn: str) -> None:
    assert _gen(f"SELECT {fn}('100')") == "SELECT CAST('100' AS DECIMAL(38, 0))"
    assert _gen(f"SELECT {fn}('100', 10)") == "SELECT CAST('100' AS DECIMAL(10, 0))"
    assert _gen(f"SELECT {fn}('100', 10, 2)") == "SELECT CAST('100' AS DECIMAL(10, 2))"

    for bad in (f"SELECT {fn}('100', 'TM9')", f"SELECT {fn}('100', 'TM9', 10)", f"SELECT {fn}('100', 'TM9', 10, 2)"):
        with pytest.raises(NotImplementedError):
            _gen(bad)


def test_try_parse_json() -> None:
    assert (
        _gen("""INSERT INTO table1 (name) SELECT TRY_PARSE_JSON('{"first":"foo", "last":"bar"}')""")
        == """INSERT INTO table1 (name) SELECT CASE WHEN JSON_VALID('{"first":"foo", "last":"bar"}') THEN CAST('{"first":"foo", "last":"bar"}' AS JSON) ELSE NULL END"""  # noqa: E501
    )


def test_trim_cast_varchar() -> None:
    assert (
        sqlglot.parse_one("SELECT TRIM(col) FROM table1").transform(trim_cast_varchar).sql(dialect="duckdb")
        == "SELECT TRIM(CAST(col AS TEXT)) FROM table1"
    )

    assert (
        sqlglot.parse_one("SELECT TRIM(col::varchar) FROM table1").transform(trim_cast_varchar).sql(dialect="duckdb")
        == "SELECT TRIM(CAST(col AS TEXT)) FROM table1"
    )

    assert (
        sqlglot.parse_one("SELECT TRIM(col::TEXT) FROM table1").transform(trim_cast_varchar).sql(dialect="duckdb")
        == "SELECT TRIM(CAST(col AS TEXT)) FROM table1"
    )


def test_trim_cast_varchar_keeps_side_and_characters() -> None:
    assert (
        sqlglot.parse_one("SELECT LTRIM(col), RTRIM(col, 'x') FROM table1")
        .transform(trim_cast_varchar)
        .sql(dialect="duckdb")
        == "SELECT LTRIM(CAST(col AS TEXT)), RTRIM(CAST(col AS TEXT), 'x') FROM table1"
    )


def test_upper_case_unquoted_identifiers() -> None:
    assert (
        sqlglot.parse_one('select name, "lower_col" as fname from "my_table"')
        .transform(upper_case_unquoted_identifiers)
        .sql()
        == 'SELECT NAME, "lower_col" AS FNAME FROM "my_table"'
    )


def test_fakesnow_duckdb_encodes_quoted_identifiers_at_codegen() -> None:
    assert _gen('SELECT "lower_col", UPPER_COL FROM "my_table"') == (
        f'SELECT "{encode_ident("lower_col")}", UPPER_COL FROM "{encode_ident("my_table")}"'
    )
    raw = exp.select(exp.Column(this=raw_identifier("parquet_col", quoted=True)))
    assert raw.sql(dialect=FakesnowDuckDB) == 'SELECT "parquet_col"'


def test_values_columns() -> None:
    assert (
        _gen("SELECT * FROM VALUES ('Amsterdam', 1)")
        == """SELECT * FROM (VALUES ('Amsterdam', 1)) AS _("COLUMN1", "COLUMN2")"""
    )

    # values without select aren't transformed
    assert _gen("INSERT INTO cities VALUES ('Amsterdam', 1)") == "INSERT INTO cities VALUES ('Amsterdam', 1)"


def test_sha256() -> None:
    # snowflake default sha2 length is 256
    assert _gen("insert into table1 (name) select sha2('foo')") == "INSERT INTO table1 (name) SELECT SHA256('foo')"
    assert _gen("insert into table1 (name) select sha2_hex('foo')") == "INSERT INTO table1 (name) SELECT SHA256('foo')"
    assert _gen("insert into table1 (name) select sha2('foo', 256)") == "INSERT INTO table1 (name) SELECT SHA256('foo')"
    assert (
        _gen("insert into table1 (name) select sha2_hex('foo', 256)")
        == "INSERT INTO table1 (name) SELECT SHA256('foo')"
    )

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


def test_numeric_agg_implicit_cast() -> None:
    # Cast SUM(amount) with column name preserved
    assert (
        _gen("SELECT SUM(amount) FROM t")
        == 'SELECT SUM(_FS_GLOBAL.MAIN._FS_TO_NUMERIC(amount)) AS "SUM(AMOUNT)" FROM t'
    )

    # Wrap inner expression of DISTINCT rather than DISTINCT itself
    assert (
        _gen("SELECT SUM(DISTINCT amount) FROM t")
        == 'SELECT SUM(DISTINCT _FS_GLOBAL.MAIN._FS_TO_NUMERIC(amount)) AS "SUM(DISTINCT AMOUNT)" FROM t'
    )

    # Cast AVG(price) with column name preserved
    assert (
        _gen("SELECT AVG(price) FROM t") == 'SELECT AVG(_FS_GLOBAL.MAIN._FS_TO_NUMERIC(price)) AS "AVG(PRICE)" FROM t'
    )

    # COUNT(name) should NOT be wrapped (not a numeric-only aggregate)
    assert _gen("SELECT COUNT(name) FROM t") == "SELECT COUNT(name) FROM t"

    # MAX(name) should NOT be wrapped
    assert _gen("SELECT MAX(name) FROM t") == "SELECT MAX(name) FROM t"

    # Already-cast args should NOT be double-wrapped
    assert (
        _gen("SELECT SUM(CAST(amount AS DOUBLE)) FROM t")
        == 'SELECT SUM(CAST(amount AS DOUBLE)) AS "SUM(CAST(AMOUNT AS DOUBLE))" FROM t'
    )
    assert (
        _gen("SELECT SUM(TO_NUMBER(amount)) FROM t")
        == 'SELECT SUM(CAST(amount AS DECIMAL(38, 0))) AS "SUM(TO_NUMBER(AMOUNT))" FROM t'
    )

    # Existing aliases should win
    assert (
        _gen("SELECT SUM(amount) AS total FROM t")
        == "SELECT SUM(_FS_GLOBAL.MAIN._FS_TO_NUMERIC(amount)) AS total FROM t"
    )

    # Non-projection contexts (e.g. window, HAVING) must not emit an inline alias
    assert (
        _gen("SELECT SUM(amount) OVER (PARTITION BY k) AS s FROM t")
        == "SELECT SUM(_FS_GLOBAL.MAIN._FS_TO_NUMERIC(amount)) OVER (PARTITION BY k) AS s FROM t"
    )

    # Multiple aggregates in one query
    result = _gen("SELECT SUM(a), COUNT(b), AVG(c) FROM t")
    assert 'SUM(_FS_GLOBAL.MAIN._FS_TO_NUMERIC(a)) AS "SUM(A)"' in result
    assert "COUNT(b)" in result  # unchanged
    assert 'AVG(_FS_GLOBAL.MAIN._FS_TO_NUMERIC(c)) AS "AVG(C)"' in result

    # Preserve function names that sqlglot normalizes internally (including STDDEV vs STDDEV_SAMP)
    assert (
        _gen("SELECT STDDEV(amount), STDDEV_SAMP(amount), VARIANCE_POP(amount) FROM t")
        == 'SELECT STDDEV(_FS_GLOBAL.MAIN._FS_TO_NUMERIC(amount)) AS "STDDEV(AMOUNT)", '
        'STDDEV(_FS_GLOBAL.MAIN._FS_TO_NUMERIC(amount)) AS "STDDEV_SAMP(AMOUNT)", '
        'VAR_POP(_FS_GLOBAL.MAIN._FS_TO_NUMERIC(amount)) AS "VARIANCE_POP(AMOUNT)" FROM t'
    )
