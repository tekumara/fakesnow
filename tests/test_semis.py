# ruff: noqa: E501

from __future__ import annotations

import json

import pytest
import snowflake.connector
import snowflake.connector.cursor

from tests.utils import dindent, indent


def test_array_cat(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select array_cat(['a', 'b'], ['c', 'd'])")
    assert indent(cur.fetchall()) == [('[\n  "a",\n  "b",\n  "c",\n  "d"\n]',)]

    # TODO: with mixed types
    # cur.execute("select array_cat(['a', 1], ['b', '2'])")
    # assert indent(cur.fetchall()) == [('[\n  "a",\n     1,\n  "b",\n  "2"\n]',)]

    # TODO: with null values
    # cur.execute("select array_cat(['a', 'b'], null)")
    # assert cur.fetchall() == [(None,)]


def test_array_flatten(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select array_flatten([[1, 2], [3]])")
    assert indent(cur.fetchall()) == [("[\n  1,\n  2,\n  3\n]",)]


def test_array_flatten_array_agg(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute(
        """
        select array_flatten(array_agg(x) within group (order by id))
        from (select 1 as id, [1, 2] as x union all select 2, [3])
        """
    )
    assert indent(cur.fetchall()) == [("[\n  1,\n  2,\n  3\n]",)]


def test_array_construct(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select array_construct(PARSE_JSON('null'), 'hello', 3.01, 4, 5);")
    assert indent(cur.fetchall()) == [('[\n  null,\n  "hello",\n  3.01,\n  4,\n  5\n]',)]


def test_array_construct_alias(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select array_construct(1, 2) as a")
    assert [c.name for c in (cur.description or ())] == ["A"]
    assert indent(cur.fetchall()) == [("[\n  1,\n  2\n]",)]


def test_array_construct_nested_alias(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select array_construct(array_construct(1, 'a'), 2) as a")
    assert indent(cur.fetchall()) == [('[\n  [\n    1,\n    "a"\n  ],\n  2\n]',)]


def test_array_cat_alias(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select array_cat(['a', 'b'], ['c', 'd']) as a")
    assert [c.name for c in (cur.description or ())] == ["A"]
    assert indent(cur.fetchall()) == [('[\n  "a",\n  "b",\n  "c",\n  "d"\n]',)]


def test_array_slice(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select array_slice(array_construct(1, 2, 3), 0, 2) as a")
    assert [c.name for c in (cur.description or ())] == ["A"]
    assert indent(cur.fetchall()) == [("[\n  1,\n  2\n]",)]


def test_array_distinct(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select array_distinct(array_construct(1, 1)) as a")
    assert [c.name for c in (cur.description or ())] == ["A"]
    assert indent(cur.fetchall()) == [("[\n  1\n]",)]


def test_array_distinct_split(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select array_distinct(split('b,a,a', ','))")
    assert indent(cur.fetchall()) == [('[\n  "b",\n  "a"\n]',)]


def test_array_sort_split(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select array_sort(split('b,a', ','))")
    assert indent(cur.fetchall()) == [('[\n  "a",\n  "b"\n]',)]


def test_array_sort_native_list_alias(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select array_max(array_sort(a))::varchar from (select regexp_substr_all('b a', '[a-z]') as a)")
    assert cur.fetchall() == [("b",)]


def test_array_sort_json_numbers(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select array_sort(parse_json('[2,1.5,1]'))")
    assert indent(cur.fetchall()) == [("[\n  1,\n  1.5,\n  2\n]",)]


def test_array_distinct_json_numbers(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select array_distinct(parse_json('[1,1.0,2,2.0]'))")
    assert indent(cur.fetchall()) == [("[\n  1,\n  2\n]",)]


def test_array_distinct_sorted_array(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select array_distinct(array_sort(split('b,a,a', ',')))")
    assert indent(cur.fetchall()) == [('[\n  "a",\n  "b"\n]',)]


def test_array_to_string_split(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select array_to_string(split('b,a', ','), '|')")
    assert cur.fetchall() == [("b|a",)]


def test_array_sort_distinct_flatten(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute(
        """
        select array_sort(array_distinct(array_flatten(array_agg(x))))
        from (select split('b,a', ',') as x union all select split('a,c', ','))
        """
    )
    assert indent(cur.fetchall()) == [('[\n  "a",\n  "b",\n  "c"\n]',)]


def test_array_cat_of_array_slice(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select array_cat(array_slice(array_construct(1, 2, 3), 0, 2), array_construct(4, 5)) as a")
    assert indent(cur.fetchall()) == [("[\n  1,\n  2,\n  4,\n  5\n]",)]


def test_array_construct_compact(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select array_construct_compact(1, 2, NULL, 3, NULL, 4)")
    assert indent(cur.fetchall()) == [("[\n  1,\n  2,\n  3,\n  4\n]",)]


def test_array_construct_compact_array_to_string(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select array_to_string(array_construct_compact('a', null, 'b'), ', ')")
    assert cur.fetchall() == [("a, b",)]


def test_array_construct_compact_array_contains(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select array_contains(2::variant, array_construct_compact(1, null, 2))")
    assert cur.fetchall() == [(True,)]


def test_array_construct_compact_array_position(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select array_position(2::variant, array_construct_compact(1, null, 2))")
    assert cur.fetchall() == [(1,)]


def test_array_construct_compact_array_slice(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select to_json(array_slice(array_construct_compact(1, null, 2, 3), 1, 3))")
    assert indent(cur.fetchall()) == [("[\n  2,\n  3\n]",)]


def test_array_construct_compact_array_distinct(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select to_json(array_distinct(array_construct_compact(1, null, 1)))")
    assert indent(cur.fetchall()) == [("[\n  1\n]",)]


def test_array_construct_compact_nested_value(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select to_json(array_construct(array_construct_compact(1, null), 2))")
    assert indent(cur.fetchall()) == [("[\n  [\n    1\n  ],\n  2\n]",)]


def test_get_path_as_varchar(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("""select parse_json('{"fruit":"banana"}'):fruit""")
    assert cur.fetchall() == [('"banana"',)]

    # converting json to varchar returns unquoted string
    cur.execute("""select parse_json('{"fruit":"banana"}'):fruit::varchar""")
    assert cur.fetchall() == [("banana",)]

    # nested json
    cur.execute("""select get_path(parse_json('{"food":{"fruit":"banana"}}'), 'food.fruit')::varchar""")
    assert cur.fetchall() == [("banana",)]

    cur.execute("""select parse_json('{"food":{"fruit":"banana"}}'):food.fruit::varchar""")
    assert cur.fetchall() == [("banana",)]

    cur.execute("""select parse_json('{"food":{"fruit":"banana"}}'):food:fruit::varchar""")
    assert cur.fetchall() == [("banana",)]

    # json number is varchar
    cur.execute("""select parse_json('{"count":42}'):count""")
    assert cur.fetchall() == [("42",)]

    # lower/upper converts to varchar (ie: no quotes) ¯\_(ツ)_/¯
    cur.execute("""select upper(parse_json('{"fruit":"banana"}'):fruit)""")
    assert cur.fetchall() == [("BANANA",)]

    cur.execute("""select lower(parse_json('{"fruit":"banana"}'):fruit)""")
    assert cur.fetchall() == [("banana",)]

    # lower/upper converts json number to varchar too
    cur.execute("""select upper(parse_json('{"count":"42"}'):count)""")
    assert cur.fetchall() == [("42",)]


def test_get_path_as_number(dcur: snowflake.connector.cursor.SnowflakeCursor):
    dcur.execute("CREATE TABLE example (j VARIANT)")
    dcur.execute("""INSERT INTO example SELECT PARSE_JSON('{"str": "100", "num" : 200}')""")

    dcur.execute("SELECT j:str::varchar as j_str_varchar, j:num::varchar as j_num_varchar FROM example")
    assert dcur.fetchall() == [{"J_STR_VARCHAR": "100", "J_NUM_VARCHAR": "200"}]

    dcur.execute("SELECT j:str::number as j_str_number, j:num::number as j_num_number FROM example")
    assert dcur.fetchall() == [{"J_STR_NUMBER": 100, "J_NUM_NUMBER": 200}]


def test_get_path_precedence(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("select {'K1': {'K2': 1}} as col where col:K1:K2 > 0")
    assert indent(cur.fetchall()) == [('{\n  "K1": {\n    "K2": 1\n  }\n}',)]

    cur.execute(
        """select parse_json('{"K1": "a", "K2": "b"}') as col, case when col:K1::VARCHAR = 'a' and col:K2::VARCHAR = 'b' then 'yes' end"""
    )
    assert indent(cur.fetchall()) == [('{\n  "K1": "a",\n  "K2": "b"\n}', "yes")]


def test_indices_cast_as_varchar(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("""select parse_json('["banana", "coconut"]')[0]::varchar""")
    assert cur.fetchall() == [("banana",)]


def test_object_construct(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute("SELECT OBJECT_CONSTRUCT('a',1,'b','BBBB', 'c',null)")

        result = cur.fetchone()
        assert isinstance(result, tuple)
        assert json.loads(result[0]) == json.loads('{\n  "a": 1,\n  "b": "BBBB"\n}')

    with conn.cursor() as cur:
        cur.execute("SELECT OBJECT_CONSTRUCT('a', 1, null, 'nulkeyed') as col")

        result = cur.fetchone()
        assert isinstance(result, tuple)
        assert json.loads(result[0]) == json.loads('{\n  "a": 1\n}')

    with conn.cursor() as cur:
        cur.execute(
            "SELECT NULL as col, OBJECT_CONSTRUCT( 'k1', 'v1', 'k2', CASE WHEN ZEROIFNULL(col) + 1 >= 2 THEN 'v2' ELSE NULL END, 'k3', 'v3')"
        )

        result = cur.fetchone()
        assert isinstance(result, tuple)
        assert json.loads(result[1]) == json.loads('{\n  "k1": "v1",\n  "k3": "v3"\n}')

    with conn.cursor() as cur:
        cur.execute(
            "SELECT 1 as col, OBJECT_CONSTRUCT( 'k1', 'v1', 'k2', CASE WHEN ZEROIFNULL(col) + 1 >= 2 THEN 'v2' ELSE NULL END, 'k3', 'v3')"
        )

        result = cur.fetchone()
        assert isinstance(result, tuple)
        assert json.loads(result[1]) == json.loads('{\n  "k1": "v1",\n  "k2": "v2",\n  "k3": "v3"\n}')


def test_object_construct_star(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create or replace table tbl (a int, b varchar)")
    cur.execute("insert into tbl values (1, 'x'), (2, null)")

    # keys are the column names, uppercased as unquoted identifiers
    cur.execute("select object_construct(*) from tbl")
    assert indent(cur.fetchall()) == [('{\n  "A": 1,\n  "B": "x"\n}',), ('{\n  "A": 2\n}',)]

    cur.execute("select object_construct_keep_null(*) from tbl")
    assert indent(cur.fetchall()) == [('{\n  "A": 1,\n  "B": "x"\n}',), ('{\n  "A": 2,\n  "B": null\n}',)]

    cur.execute("select object_construct(t.*) from tbl as t")
    assert indent(cur.fetchall()) == [('{\n  "A": 1,\n  "B": "x"\n}',), ('{\n  "A": 2\n}',)]

    # a qualified star only includes the columns of the source it names
    cur.execute("create or replace table other (a int, c varchar)")
    cur.execute("insert into other values (1, 'y'), (2, null)")
    cur.execute("select object_construct(t.*) from tbl as t join other as o on t.a = o.a")
    assert indent(cur.fetchall()) == [('{\n  "A": 1,\n  "B": "x"\n}',), ('{\n  "A": 2\n}',)]


def test_object_construct_star_preserves_json_nulls(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create or replace table tbl (id int, sql_null variant, json_null variant, nested variant)")
    cur.execute("insert into tbl select 1, null, parse_json('null'), parse_json('{\"x\":null,\"y\":1}')")

    cur.execute("select object_construct(*) from tbl")
    assert indent(cur.fetchall()) == [
        ('{\n  "ID": 1,\n  "JSON_NULL": null,\n  "NESTED": {\n    "x": null,\n    "y": 1\n  }\n}',)
    ]


def test_object_construct_keep_null_qualified_star(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create or replace table tbl (a int, b varchar)")
    cur.execute("insert into tbl values (1, 'x'), (2, null)")

    cur.execute("select object_construct_keep_null(t.*) from tbl as t")
    assert indent(cur.fetchall()) == [('{\n  "A": 1,\n  "B": "x"\n}',), ('{\n  "A": 2,\n  "B": null\n}',)]


def test_object_construct_star_duplicate_key(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create or replace table tbl (a int, b varchar)")
    cur.execute("insert into tbl values (1, 'x')")
    cur.execute("create or replace table other (a int, c varchar)")
    cur.execute("insert into other values (1, 'y')")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc:
        cur.execute("select object_construct(*) from tbl as t join other as o on t.a = o.a")

    assert (exc.value.errno, exc.value.sqlstate) == (100103, "22000")


def test_object_construct_duplicate_key(cur: snowflake.connector.cursor.SnowflakeCursor):
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as exc:
        cur.execute("select object_construct('a', 1, 'a', 2)")

    assert (exc.value.errno, exc.value.sqlstate) == (100103, "22000")


def test_to_variant(conn: snowflake.connector.SnowflakeConnection):
    with conn.cursor() as cur:
        cur.execute("SELECT TO_VARIANT('hello')")
        result = cur.fetchone()
        assert isinstance(result, tuple)
        assert json.loads(result[0]) == "hello"

    with conn.cursor() as cur:
        cur.execute("SELECT TO_VARIANT(OBJECT_CONSTRUCT('a', 1, 'b', 'BBBB'))")
        result = cur.fetchone()
        assert isinstance(result, tuple)
        assert json.loads(result[0]) == {"a": 1, "b": "BBBB"}

    with conn.cursor() as cur:
        cur.execute("SELECT TO_VARIANT(42)")
        result = cur.fetchone()
        assert isinstance(result, tuple)
        assert json.loads(result[0]) == 42


def test_structured_types(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create or replace table structured (names array(varchar), attrs object(a int))")
    cur.execute(
        "insert into structured(names, attrs) "
        "select ['A', 'B']::array(varchar), object_construct('a', 1)::object(a int)"
    )

    cur.execute("select names from structured")
    assert indent(cur.fetchall()) == [('[\n  "A",\n  "B"\n]',)]

    cur.execute("select names[0]::varchar from structured")
    assert cur.fetchall() == [("A",)]

    cur.execute("select attrs from structured")
    assert indent(cur.fetchall()) == [('{\n  "a": 1\n}',)]

    cur.execute("select attrs['a']::number from structured")
    assert cur.fetchall() == [(1,)]

    cur.execute("create or replace table structured_nn (attrs object(a int not null) not null)")
    cur.execute("insert into structured_nn(attrs) select object_construct('a', 1)::object(a int not null)")
    cur.execute("select attrs['a']::number from structured_nn")
    assert cur.fetchall() == [(1,)]


def test_semi_structured_types(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create or replace table semis (emails array, names object, notes variant)")
    cur.execute(
        """insert into semis(emails, names, notes) SELECT ['A', 'B'], OBJECT_CONSTRUCT('k','v1'), ARRAY_CONSTRUCT('foo')::VARIANT"""
    )
    cur.execute(
        """insert into semis(emails, names, notes) SELECT ['C','D'], parse_json('{"k": "v2"}'), parse_json('{"b": "ar"}')"""
    )

    # results are returned as strings, because the underlying type is JSON (duckdb) / VARIANT (snowflake)

    cur.execute("select emails from semis")
    assert indent(cur.fetchall()) == [('[\n  "A",\n  "B"\n]',), ('[\n  "C",\n  "D"\n]',)]

    cur.execute("select emails[0] from semis")
    assert cur.fetchall() == [('"A"',), ('"C"',)]

    cur.execute("select names['k'] from semis")
    assert cur.fetchall() == [('"v1"',), ('"v2"',)]

    cur.execute("select notes[0] from semis")
    assert cur.fetchall() == [('"foo"',), (None,)]

    cur.execute(
        """
            SELECT OBJECT_CONSTRUCT('key_1', 'one', 'key_2', NULL) AS WITHOUT_KEEP_NULL,
                   OBJECT_CONSTRUCT_KEEP_NULL('key_1', 'one', 'key_2', NULL) AS KEEP_NULL_1,
                   OBJECT_CONSTRUCT_KEEP_NULL('key_1', 'one', NULL, 'two') AS KEEP_NULL_2
        """
    )
    assert indent(cur.fetchall()) == [
        ('{\n  "key_1": "one"\n}', '{\n  "key_1": "one",\n  "key_2": null\n}', '{\n  "key_1": "one"\n}')
    ]


def test_object_key_with_period(cur: snowflake.connector.cursor.SnowflakeCursor):
    # Keys that contain periods must be treated as literal key names, not JSONPath expressions.
    # e.g. obj['a.b'] is a single key containing a period, not a nested path a -> b.
    cur.execute("""create or replace table dotkeys (obj variant)""")
    cur.execute("""insert into dotkeys select parse_json('{"a.b": "val1"}')""")

    cur.execute("select obj['a.b'] from dotkeys")
    assert cur.fetchall() == [('"val1"',)]

    cur.execute("select obj['a.b']::string from dotkeys")
    assert cur.fetchall() == [("val1",)]

    # A missing key should return NULL, not raise an error
    cur.execute("select obj['x.y']::string from dotkeys")
    assert cur.fetchall() == [(None,)]


def test_try_parse_json(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("""SELECT TRY_PARSE_JSON('{"first":"foo", "last":"bar"}') AS j""")
    assert dindent(dcur.fetchall()) == [{"J": '{\n  "first": "foo",\n  "last": "bar"\n}'}]

    dcur.execute("""SELECT TRY_PARSE_JSON('{invalid: ,]') AS j""")
    assert dcur.fetchall() == [{"J": None}]
