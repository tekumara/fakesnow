import pytest
import snowflake.connector

# Snowflake records constraints on standard tables but only enforces NOT NULL, see
# https://docs.snowflake.com/en/sql-reference/constraints-overview


def test_unique_key_is_not_enforced_on_standard_table(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create or replace table example (id int, name varchar, unique (name))")
    cur.execute("insert into example values (1, 'a')")
    cur.execute("insert into example values (2, 'a')")

    assert cur.execute("select count(*) from example").fetchone() == (2,)


def test_primary_key_is_not_enforced_on_standard_table(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create or replace table example (id int primary key, name varchar)")
    cur.execute("insert into example values (1, 'a')")
    cur.execute("insert into example values (1, 'b')")

    assert cur.execute("select count(*) from example").fetchone() == (2,)


def test_foreign_key_is_not_enforced_on_standard_table(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create or replace table parent (id int primary key)")
    cur.execute("create or replace table child (id int, parent_id int, foreign key (parent_id) references parent(id))")
    cur.execute("insert into child values (1, 99)")

    assert cur.execute("select count(*) from child").fetchone() == (1,)


def test_unique_key_is_not_enforced_on_temporary_table(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create or replace temporary table example (id int, name varchar, unique (name))")
    cur.execute("insert into example values (1, 'a')")
    cur.execute("insert into example values (2, 'a')")

    assert cur.execute("select count(*) from example").fetchone() == (2,)


def test_show_keys_reports_declared_keys_after_duplicates_are_inserted(
    dcur: snowflake.connector.cursor.DictCursor,
):
    dcur.execute('create or replace table "orders" ("order_id" int primary key, "code" varchar unique)')
    dcur.execute('insert into "orders" values (1, %s), (1, %s)', ("a", "a"))

    dcur.execute('show primary keys in table "orders"')
    assert [(row["table_name"], row["column_name"]) for row in dcur.fetchall()] == [("orders", "order_id")]

    dcur.execute('show unique keys in table "orders"')
    assert [(row["table_name"], row["column_name"]) for row in dcur.fetchall()] == [("orders", "code")]


def test_primary_key_columns_are_not_null(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create or replace table example (id int primary key, name varchar)")

    with pytest.raises(snowflake.connector.errors.IntegrityError) as excinfo:
        dcur.execute("insert into example values (null, 'a')")

    assert excinfo.value.errno == 100072


def test_keys_added_with_alter_are_not_enforced(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create or replace table example (id int, name varchar)")
    dcur.execute("alter table example add constraint example_uk unique (name)")
    dcur.execute("alter table example add primary key (id)")
    dcur.execute("insert into example values (1, 'a'), (1, 'a')")

    dcur.execute("select count(*) as cnt from example")
    assert dcur.fetchone() == {"CNT": 2}

    dcur.execute("describe table example")
    assert [(row["name"], row["primary key"], row["unique key"]) for row in dcur.fetchall()] == [
        ("ID", "Y", "N"),
        ("NAME", "N", "Y"),
    ]


def test_primary_key_added_with_alter_does_not_enforce_not_null(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create or replace table example (id int, name varchar)")
    dcur.execute("alter table example add primary key (id)")
    dcur.execute("insert into example values (null, 'a')")

    dcur.execute("describe table example")
    assert [(row["name"], row["null?"], row["primary key"]) for row in dcur.fetchall()] == [
        ("ID", "Y", "Y"),
        ("NAME", "Y", "N"),
    ]


def test_hybrid_tables_report_their_declared_keys(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create or replace hybrid table example (id int primary key, code varchar unique)")

    dcur.execute("describe table example")
    assert [(row["name"], row["primary key"], row["unique key"]) for row in dcur.fetchall()] == [
        ("ID", "Y", "N"),
        ("CODE", "N", "Y"),
    ]

    dcur.execute("show primary keys in table example")
    assert [(row["table_name"], row["column_name"]) for row in dcur.fetchall()] == [("EXAMPLE", "ID")]

    dcur.execute("show unique keys in table example")
    assert [(row["table_name"], row["column_name"]) for row in dcur.fetchall()] == [("EXAMPLE", "CODE")]


def test_keys_follow_a_renamed_column(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create or replace table example (id int primary key, code varchar unique)")
    dcur.execute("alter table example rename column id to new_id")

    dcur.execute("show primary keys in table example")
    assert [row["column_name"] for row in dcur.fetchall()] == ["NEW_ID"]

    dcur.execute("describe table example")
    assert [(row["name"], row["primary key"]) for row in dcur.fetchall()] == [("NEW_ID", "Y"), ("CODE", "N")]


def test_keys_are_dropped_with_their_column(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create or replace table example (id int primary key, code varchar unique)")
    dcur.execute("alter table example drop column code")
    dcur.execute("alter table example add column code varchar")

    dcur.execute("show unique keys in table example")
    assert dcur.fetchall() == []

    dcur.execute("describe table example")
    assert [(row["name"], row["primary key"], row["unique key"]) for row in dcur.fetchall()] == [
        ("ID", "Y", "N"),
        ("CODE", "N", "N"),
    ]


def test_hybrid_tables_still_enforce_keys_added_with_alter(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create or replace hybrid table example (id int primary key, name varchar)")
    dcur.execute("alter table example add constraint example_uk unique (name)")
    dcur.execute("insert into example values (1, 'a')")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        dcur.execute("insert into example values (2, 'a')")

    assert excinfo.value.errno == 200006


def test_describe_reports_declared_keys_for_a_quoted_table_name(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute('create or replace table "lower_case" ("id" int primary key, "code" varchar unique)')
    dcur.execute('describe table "lower_case"')

    assert [(row["name"], row["primary key"], row["unique key"]) for row in dcur.fetchall()] == [
        ("id", "Y", "N"),
        ("code", "N", "Y"),
    ]


@pytest.mark.parametrize(
    "ddl",
    [
        "create or replace table example (a int, b int, c int, unique (a, b), unique (c))",
        "create or replace table example (c varchar unique, a int, b int, unique (a, b))",
    ],
)
def test_dropping_a_column_keeps_other_keys(dcur: snowflake.connector.cursor.DictCursor, ddl: str):
    dcur.execute(ddl)
    dcur.execute("alter table example drop column c")

    dcur.execute("show unique keys in table example")
    assert [(row["table_name"], row["column_name"]) for row in dcur.fetchall()] == [
        ("EXAMPLE", "A"),
        ("EXAMPLE", "B"),
    ]


def test_dropping_a_column_from_composite_key_drops_the_entire_key(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create or replace table example (a int, b int, unique (a, b))")
    dcur.execute("alter table example drop column a")

    dcur.execute("show unique keys in table example")
    assert dcur.fetchall() == []

    dcur.execute("describe table example")
    assert [(row["name"], row["unique key"]) for row in dcur.fetchall()] == [("B", "N")]


def test_drop_unique_stops_enforcing_a_hybrid_unique_key(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create hybrid table example (id int primary key, code varchar unique)")

    cur.execute("alter table example drop unique (code)")
    assert cur.fetchall() == [("Statement executed successfully.",)]

    cur.execute("insert into example values (1, 'a'), (2, 'a')")
    assert cur.execute("select count(*) from example").fetchone() == (2,)


def test_drop_unique_removes_a_named_key(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create hybrid table example (id int primary key, code varchar unique, b varchar)")
    dcur.execute("alter table example add constraint example_unique_b unique (b)")

    dcur.execute("alter table example drop unique (b)")

    dcur.execute("show indexes in table example")
    assert sorted(row["name"] for row in dcur.fetchall()) == [
        "SYS_INDEX_EXAMPLE_PRIMARY",
        "SYS_INDEX_EXAMPLE_UNIQUE_CODE",
    ]


def test_drop_unique_on_standard_table(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create table example (id int, code varchar unique)")

    dcur.execute("alter table example drop unique (code)")

    dcur.execute("show unique keys in table example")
    assert dcur.fetchall() == []


def test_drop_unique_missing_key(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create hybrid table example (id int primary key, code varchar)")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("alter table example drop unique (code)")

    assert excinfo.value.errno == 1450
    assert excinfo.value.raw_msg == "SQL compilation error:\nconstraint 'UNIQUE KEYon' does not exist"


def test_hybrid_unique_key_is_enforced_after_rename_column(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create hybrid table example (id int primary key, code varchar unique)")
    cur.execute("insert into example values (1, 'a')")

    cur.execute("alter table example rename column code to name")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("insert into example values (2, 'a')")
    assert excinfo.value.errno == 200006


def test_hybrid_unique_key_is_enforced_after_rename_table(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create hybrid table example_temp (id int primary key, code varchar unique)")
    cur.execute("insert into example_temp values (1, 'a')")

    cur.execute("alter table example_temp rename to example")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("insert into example values (2, 'a')")
    assert excinfo.value.errno == 200006


def test_hybrid_unique_key_is_dropped_with_its_column(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create hybrid table example (id int primary key, a varchar, b varchar, unique (a, b))")

    dcur.execute("alter table example drop column a")

    dcur.execute("show indexes in table example")
    assert [row["name"] for row in dcur.fetchall()] == ["SYS_INDEX_EXAMPLE_PRIMARY"]


def test_hybrid_failed_alter_keeps_unique_key(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create hybrid table example (id int primary key, code varchar unique, b varchar)")
    cur.execute("insert into example values (1, 'a', 'x')")

    with pytest.raises(snowflake.connector.errors.ProgrammingError, match="already exists"):
        cur.execute("alter table example rename column b to code")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("insert into example values (2, 'a', 'y')")
    assert excinfo.value.errno == 200006


def test_hybrid_unique_index_names_do_not_collide_across_tables(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("create hybrid table a_b (id int primary key, x varchar, constraint c unique (x))")
    cur.execute("create hybrid table a (id int primary key, x varchar, constraint b_c unique (x))")

    cur.execute("insert into a values (1, 'dup')")
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("insert into a values (2, 'dup')")
    assert excinfo.value.errno == 200006


def test_drop_unique_with_comma_quoted_column_and_multiline(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute(
        'create hybrid table example (id int primary key, "last,first" varchar, b varchar, unique ("last,first", b))'
    )

    dcur.execute('alter table example drop unique (\n  "last,first",\n  b\n)')

    dcur.execute("show indexes in table example")
    assert [row["name"] for row in dcur.fetchall()] == ["SYS_INDEX_EXAMPLE_PRIMARY"]


def test_drop_unique_on_keyword_column(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create hybrid table example (id int primary key, top varchar unique)")

    dcur.execute("alter table example drop unique (top)")

    dcur.execute("show indexes in table example")
    assert [row["name"] for row in dcur.fetchall()] == ["SYS_INDEX_EXAMPLE_PRIMARY"]


@pytest.mark.parametrize("columns", ["code from other_table", "code,,region"])
def test_drop_unique_rejects_malformed_column_list(cur: snowflake.connector.cursor.SnowflakeCursor, columns: str):
    cur.execute("create hybrid table example (id int primary key, code varchar, region varchar, unique (code, region))")
    cur.execute("insert into example values (1, 'a', 'nz')")

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute(f"alter table example drop unique ({columns})")
    assert excinfo.value.errno == 1003

    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("insert into example values (2, 'a', 'nz')")
    assert excinfo.value.errno == 200006


def test_drop_unique_on_column_named_with_clustering(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create hybrid table example (id int primary key, clustering_code varchar unique)")

    dcur.execute("alter table example drop unique (clustering_code)")

    dcur.execute("show indexes in table example")
    assert [row["name"] for row in dcur.fetchall()] == ["SYS_INDEX_EXAMPLE_PRIMARY"]


def test_drop_unique_if_exists_on_missing_table(cur: snowflake.connector.cursor.SnowflakeCursor):
    cur.execute("alter table if exists missing drop unique (code)")
    assert cur.fetchall() == [("Statement executed successfully.",)]


def test_drop_unique_on_missing_table(cur: snowflake.connector.cursor.SnowflakeCursor):
    with pytest.raises(snowflake.connector.errors.ProgrammingError) as excinfo:
        cur.execute("alter table missing drop unique (code)")
    assert excinfo.value.errno == 2003


def test_hybrid_add_unique_with_duplicates_raises_programming_error(dcur: snowflake.connector.cursor.DictCursor):
    dcur.execute("create hybrid table example (id int primary key, code varchar)")
    dcur.execute("insert into example values (1, 'a'), (2, 'a')")

    with pytest.raises(snowflake.connector.errors.ProgrammingError):
        dcur.execute("alter table example add constraint u_code unique (code)")

    dcur.execute("show indexes in table example")
    assert [row["name"] for row in dcur.fetchall()] == ["SYS_INDEX_EXAMPLE_PRIMARY"]
